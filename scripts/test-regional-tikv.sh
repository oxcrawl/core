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
  browser_handoff=tikv::store::tests::browser_handoff_uses_queue_hints_and_reports_rate_deadline
  stopped_delivery=tikv::store::tests::stopped_delivery_is_atomic_across_redelivery_and_lost_commit_reply
  direct_admission=direct_admission_leases_atomically_and_recovers_after_expiry
  selected_tests=(python3 "$script_dir/run-selected-rust-tests.py")
  # Direct admission registers a regional contract. Keep that store separate
  # from the integration tests that also exercise unregistered clusters.
  bash "$0" "${selected_tests[@]}" -p crawl4rs-control --test tikv_live \
    --ignored --test-threads 1 --skip "$direct_admission"
  bash "$0" env OXCRAWL_TIKV_SHARD_PAGE_USAGE=1 \
    "${selected_tests[@]}" -p crawl4rs-control --test tikv_live --ignored --exact \
    atomic_admission_and_publication_survive_replica_replacement
  bash "$0" "${selected_tests[@]}" -p crawl4rs-control --test tikv_live --ignored --exact "$direct_admission"
  bash "$0" env OXCRAWL_CLUSTER_REGION=ap-northeast-1 OXCRAWL_PARTITIONS=256 \
    "${selected_tests[@]}" -p crawl4rs-server --test regional_admission --ignored
  pending_age=tikv::store::tests::oldest_pending_age_tracks_lane_and_survives_legacy_dequeue
  bash "$0" "${selected_tests[@]}" -p crawl4rs-control --lib --ignored --exact "$pending_age"
  if [[ ${1:-} == --state-only ]]; then
    exit 0
  fi
  bash "$0" --restart
  bash "$0" --failover
  bash "$0" --pd-failover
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
  bash "$0" cargo test --locked -p crawl4rs-control --lib tikv::store::tests -- --ignored --test-threads=1 \
    --skip "$browser_handoff" --skip "$stopped_delivery" --skip "$pending_age"
  bash "$0" "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    signing_broker::tests::broker_persists_before_release_and_fences_stale_and_failed_archives
  bash "$0" "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    origin_limiter::tests::captured_lease_authorizes_child_tasks_and_rejects_stale_tokens
  bash "$0" "${selected_tests[@]}" -p crawl4rs-server --lib --ignored --exact \
    tests::batch_503_retry_publishes_one_terminal_result
  exit
fi
mode=steady
replicas=1
pd_members=1
unset OXCRAWL_TEST_TIKV_DISRUPTION
storage=(--tmpfs /fixture:rw,size=768m)
case ${1:-} in
  --restart)
    shift
    mode=restart
    # The same disposable volume must survive the TiKV process restart.
    storage=(--volume /fixture)
    ;;
  --failover)
    shift
    mode=failover
    replicas=3
    ;;
  --pd-failover)
    shift
    mode=pd-failover
    replicas=3
    pd_members=3
    ;;
esac
if (( $# == 0 )); then
  set -- python3 "$script_dir/run-selected-rust-tests.py" -p crawl4rs-control \
    --test tikv_live --ignored --exact direct_admission_leases_atomically_and_recovers_after_expiry
fi
command -v curl >/dev/null
source "$script_dir/fixtures/container.sh"
fixture_init TiKV
# Keep this disposable fixture independent of the runner's free disk space.
printf '[storage]\nreserve-space = "0MB"\n' > "$fixture_dir/tikv.toml"
if [[ -n ${CORE_TEST_TIKV_BLOCK_CACHE:-} ]]; then
  [[ $CORE_TEST_TIKV_BLOCK_CACHE =~ ^[1-9][0-9]*MiB$ ]] || {
    echo "CORE_TEST_TIKV_BLOCK_CACHE must be a positive MiB value" >&2
    exit 2
  }
  printf '\n[storage.block-cache]\ncapacity = "%s"\n' "$CORE_TEST_TIKV_BLOCK_CACHE" >> "$fixture_dir/tikv.toml"
fi
read -r -a ports < <(python3 - "$((2 * (pd_members + replicas)))" <<'PYTHON'
import socket
import sys
sockets = [socket.socket() for _ in range(int(sys.argv[1]))]
for sock in sockets:
    sock.bind(('127.0.0.1', 0))
print(*(sock.getsockname()[1] for sock in sockets))
for sock in sockets:
    sock.close()
PYTHON
)
pd_ids=()
pd_addresses=()
initial_members=()
for (( index = 0; index < pd_members; index++ )); do
  pd_addresses+=("127.0.0.1:${ports[index * 2]}")
  initial_members+=("pd-$index=http://127.0.0.1:${ports[index * 2 + 1]}")
done
pd_endpoints=$(IFS=,; printf '%s' "${pd_addresses[*]}")
initial_cluster=$(IFS=,; printf '%s' "${initial_members[*]}")
printf 'initial-cluster-token = "core-fixture-%s"\n' "${ports[0]}" > "$fixture_dir/pd.toml"
for (( index = 0; index < pd_members; index++ )); do
  address=${pd_addresses[index]}
  peer="http://127.0.0.1:${ports[index * 2 + 1]}"
  fixture_start "pd-$index" --network host --memory 512m \
    -v "$fixture_dir/pd.toml:/fixture-pd.toml:ro,z" \
    "${CORE_TEST_PD_IMAGE:-docker.io/pingcap/pd@sha256:507b401ece53aba15db9628a90a1e350c3cd1b9b39c086c708e2e88541b0e7fd}" \
    --name="pd-$index" --client-urls="http://$address" --advertise-client-urls="http://$address" \
    --peer-urls="$peer" --advertise-peer-urls="$peer" --initial-cluster="$initial_cluster" \
    --config=/fixture-pd.toml
  printf '%s\t%s\n' "$address" "$fixture_id" >> "$fixture_dir/pd.tsv"
  pd_ids+=("$fixture_id")
done
status_ports=()
kv_ids=()
for (( index = 0; index < replicas; index++ )); do
  offset=$((2 * (pd_members + index)))
  kv_port=${ports[offset]}
  status_port=${ports[offset + 1]}
  # TiKV checks this limit at startup independently of the test container memory.
  fixture_start "tikv-$index" --network host --memory "${CORE_TEST_TIKV_MEMORY:-1536m}" --ulimit nofile=262144:262144 \
    "${storage[@]}" -v "$fixture_dir/tikv.toml:/fixture-config.toml:ro,z" \
    "${CORE_TEST_TIKV_IMAGE:-docker.io/pingcap/tikv@sha256:cdb681d570c490424d69ecc1ecda6865999f2b86ae3b2d2cb070989bf4d2701d}" \
    --data-dir=/fixture --config=/fixture-config.toml \
    --addr="127.0.0.1:$kv_port" --advertise-addr="127.0.0.1:$kv_port" \
    --status-addr="127.0.0.1:$status_port" --pd="$pd_endpoints"
  printf '127.0.0.1:%s\t%s\n' "$kv_port" "$fixture_id" >> "$fixture_dir/stores.tsv"
  status_ports+=("$status_port")
  kv_ids+=("$fixture_id")
done

fixture_is_ready() {
  local address port
  for address in "${pd_addresses[@]}"; do
    curl -fsS --max-time 1 "http://$address/health" >/dev/null 2>&1 || return 1
  done
  for port in "${status_ports[@]}"; do
    curl -fsS --max-time 1 "http://127.0.0.1:$port/status" >/dev/null 2>&1 || return 1
  done
}

fixture_ready=0
for attempt in $(seq 1 60); do
  if fixture_is_ready; then
    fixture_ready=1
    break
  fi
  sleep 1
done
if [[ "$fixture_ready" != 1 ]]; then
  for id in "${pd_ids[@]}" "${kv_ids[@]}"; do
    "$fixture_runtime" logs --tail 20 "$id" >&2
  done
  exit 1
fi

export OXCRAWL_TEST_TIKV_PD="$pd_endpoints"
if [[ "$mode" != steady ]]; then
  export OXCRAWL_TEST_TIKV_DISRUPTION="$script_dir/fixtures/tikv_disruption.py"
  export OXCRAWL_TEST_TIKV_DISRUPTION_MODE="$mode"
  export OXCRAWL_TEST_TIKV_DISRUPTION_RUNTIME="$fixture_runtime"
  export OXCRAWL_TEST_TIKV_DISRUPTION_STORES="$fixture_dir/stores.tsv"
  export OXCRAWL_TEST_TIKV_DISRUPTION_PD_MEMBERS="$fixture_dir/pd.tsv"
  if [[ "$mode" == restart ]]; then
    export OXCRAWL_TEST_TIKV_STATUS="127.0.0.1:${status_ports[0]}"
  fi
  if [[ "$mode" == failover || "$mode" == pd-failover ]]; then
    python3 "$OXCRAWL_TEST_TIKV_DISRUPTION" ready
  fi
fi
"$@"
