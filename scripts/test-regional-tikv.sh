#!/usr/bin/env bash
# Isolated, disposable local test only. Never reads production PD credentials.
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
if [[ $# == 0 || ${1:-} == --state-only ]]; then
  if (( $# > 1 )); then
    echo "Usage: $0 --state-only" >&2
    exit 2
  fi
  # Scans can see leftover queue entries, and protocol registration requires an
  # empty legacy frontier. Give these groups independent stores.
  browser_handoff=tikv::tests::browser_handoff_uses_queue_hints_and_reports_rate_deadline
  stopped_delivery=tikv::tests::stopped_delivery_is_atomic_across_redelivery_and_lost_commit_reply
  direct_admission=direct_admission_leases_atomically_and_recovers_after_expiry
  selected_tests=(python3 "$script_dir/run-selected-rust-tests.py")
  # Direct admission registers a regional contract. Keep that store separate
  # from the integration tests that also exercise unregistered clusters.
  bash "$0" "${selected_tests[@]}" -p crawl4rs-control --test tikv_live \
    --ignored --test-threads 1 --skip "$direct_admission"
  bash "$0" "${selected_tests[@]}" -p crawl4rs-control --test tikv_live --ignored --exact "$direct_admission"
  bash "$0" env OXCRAWL_CLUSTER_REGION=ap-northeast-1 OXCRAWL_PARTITIONS=256 \
    "${selected_tests[@]}" -p crawl4rs-server --test regional_admission --ignored
  if [[ ${1:-} == --state-only ]]; then
    exit 0
  fi
  bash "$0" --restart
  bash "$0" env OXCRAWL_CLUSTER_REGION=ap-northeast-1 OXCRAWL_PARTITIONS=256 \
    "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    internal::readiness_tests::synchronous_page_executes_over_loopback_and_persists_once
  bash "$0" env OXCRAWL_CLUSTER_REGION=ap-northeast-1 OXCRAWL_PARTITIONS=256 \
    "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    internal::readiness_tests::synchronous_browser_page_uses_direct_browser_lane
  bash "$0" "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    internal::readiness_tests::fetch_metrics_requires_a_token_and_exports_partition_pulls
  bash "$0" "${selected_tests[@]}" -p crawl4rs-control --lib --ignored --exact "$browser_handoff"
  bash "$0" "${selected_tests[@]}" -p crawl4rs-control --lib --ignored --exact "$stopped_delivery"
  bash "$0" cargo test --locked -p crawl4rs-control --lib tikv::tests -- --ignored --test-threads=1 \
    --skip "$browser_handoff" --skip "$stopped_delivery"
  bash "$0" "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    signing_broker::tests::broker_persists_before_release_and_fences_stale_and_failed_archives
  bash "$0" "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    origin_limiter::tests::captured_lease_authorizes_child_tasks_and_rejects_stale_tokens
  bash "$0" "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    tests::batch_503_retry_publishes_one_terminal_result
  exit
fi
restart_fixture=0
unset OXCRAWL_TEST_TIKV_RESTART_ID OXCRAWL_TEST_TIKV_RESTART_RUNTIME
storage=(--tmpfs /fixture:rw,size=768m)
if [[ ${1:-} == --restart ]]; then
  shift
  restart_fixture=1
  # The same disposable volume must survive the TiKV process restart.
  storage=(--volume /fixture)
  if (( $# == 0 )); then
    set -- python3 "$script_dir/run-selected-rust-tests.py" -p crawl4rs-control \
      --test tikv_live --ignored --exact direct_admission_leases_atomically_and_recovers_after_expiry
  fi
fi
command -v curl >/dev/null
source "$script_dir/fixtures/container.sh"
fixture_init TiKV
# Keep this disposable fixture independent of the runner's free disk space.
printf '[storage]\nreserve-space = "0MB"\n' > "$fixture_dir/tikv.toml"
read -r pd_port peer_port kv_port status_port < <(python3 - <<'PY'
import socket
sockets = [socket.socket() for _ in range(4)]
for sock in sockets:
    sock.bind(('127.0.0.1', 0))
print(*(sock.getsockname()[1] for sock in sockets))
for sock in sockets:
    sock.close()
PY
)
fixture_start pd --network host --memory 512m \
  docker.io/pingcap/pd@sha256:507b401ece53aba15db9628a90a1e350c3cd1b9b39c086c708e2e88541b0e7fd \
  --name=local --client-urls="http://127.0.0.1:$pd_port" --peer-urls="http://127.0.0.1:$peer_port" \
  --advertise-client-urls="http://127.0.0.1:$pd_port" --advertise-peer-urls="http://127.0.0.1:$peer_port" \
  --initial-cluster="local=http://127.0.0.1:$peer_port"
pd_id=$fixture_id
fixture_start tikv --network host --memory 1536m \
  "${storage[@]}" -v "$fixture_dir/tikv.toml:/fixture-config.toml:ro,Z" \
  docker.io/pingcap/tikv@sha256:cdb681d570c490424d69ecc1ecda6865999f2b86ae3b2d2cb070989bf4d2701d \
  --data-dir=/fixture --config=/fixture-config.toml \
  --addr="127.0.0.1:$kv_port" --advertise-addr="127.0.0.1:$kv_port" \
  --status-addr="127.0.0.1:$status_port" --pd="127.0.0.1:$pd_port"
kv_id=$fixture_id
fixture_ready=0
for attempt in $(seq 1 60); do
  if curl -fsS --max-time 1 "http://127.0.0.1:$pd_port/health" >/dev/null 2>&1 \
    && curl -fsS --max-time 1 "http://127.0.0.1:$status_port/status" >/dev/null 2>&1; then
    fixture_ready=1
    break
  fi
  sleep 1
done
if [[ "$fixture_ready" != 1 ]]; then
  "$fixture_runtime" logs --tail 20 "$pd_id" >&2
  "$fixture_runtime" logs --tail 20 "$kv_id" >&2
  exit 1
fi
if (( restart_fixture )); then
  export OXCRAWL_TEST_TIKV_RESTART_ID="$kv_id"
  export OXCRAWL_TEST_TIKV_RESTART_RUNTIME="$fixture_runtime"
fi
OXCRAWL_TEST_TIKV_PD="127.0.0.1:$pd_port" "$@"
