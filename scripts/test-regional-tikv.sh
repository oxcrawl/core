#!/usr/bin/env bash
# Isolated, disposable local test only. Never reads production PD credentials.
set -euo pipefail
if [[ $# == 0 ]]; then
  # Scans can see leftover queue entries, and protocol registration requires an
  # empty legacy frontier. Give these groups independent stores.
  browser_handoff=tikv::tests::browser_handoff_uses_queue_hints_and_reports_rate_deadline
  stopped_delivery=tikv::tests::stopped_delivery_is_atomic_across_redelivery_and_lost_commit_reply
  bash "$0" cargo test --locked -p crawl4rs-control --test tikv_live -- --ignored --test-threads=1
  bash "$0" cargo test --locked -p crawl4rs-control --lib "$browser_handoff" -- --ignored --exact
  bash "$0" cargo test --locked -p crawl4rs-control --lib "$stopped_delivery" -- --ignored --exact
  bash "$0" cargo test --locked -p crawl4rs-control --lib tikv::tests -- --ignored --test-threads=1 \
    --skip "$browser_handoff" --skip "$stopped_delivery"
  bash "$0" cargo test --locked -p crawl4rs-server --lib signing_broker::tests::broker_persists_before_release_and_fences_stale_and_failed_archives -- --ignored --exact
  bash "$0" cargo test --locked -p crawl4rs-server --lib origin_limiter::tests::captured_lease_authorizes_child_tasks_and_rejects_stale_tokens -- --ignored --exact
  bash "$0" cargo test --locked -p crawl4rs-server --lib tests::batch_503_retry_publishes_one_terminal_result -- --ignored --exact
  exit
fi
command -v podman >/dev/null
command -v curl >/dev/null
fixture_suffix="$$-$(date +%s)"
pd_name="core-contract-pd-$fixture_suffix"
kv_name="core-contract-kv-$fixture_suffix"
fixture_dir=$(mktemp -d)
cleanup() {
  podman rm -f --time 1 --volumes "$kv_name" "$pd_name" >/dev/null 2>&1 || true
  rm -f -- "$fixture_dir/tikv.toml"
  rmdir -- "$fixture_dir"
}
trap cleanup EXIT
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
podman run -d --name "$pd_name" --network host --memory 512m \
  docker.io/pingcap/pd@sha256:507b401ece53aba15db9628a90a1e350c3cd1b9b39c086c708e2e88541b0e7fd \
  --name=local --client-urls="http://127.0.0.1:$pd_port" --peer-urls="http://127.0.0.1:$peer_port" \
  --advertise-client-urls="http://127.0.0.1:$pd_port" --advertise-peer-urls="http://127.0.0.1:$peer_port" \
  --initial-cluster="local=http://127.0.0.1:$peer_port" >/dev/null
podman run -d --name "$kv_name" --network host --memory 1536m \
  --tmpfs /fixture:rw,size=768m -v "$fixture_dir/tikv.toml:/fixture-config.toml:ro,Z" \
  docker.io/pingcap/tikv@sha256:cdb681d570c490424d69ecc1ecda6865999f2b86ae3b2d2cb070989bf4d2701d \
  --data-dir=/fixture --config=/fixture-config.toml \
  --addr="127.0.0.1:$kv_port" --advertise-addr="127.0.0.1:$kv_port" \
  --status-addr="127.0.0.1:$status_port" --pd="127.0.0.1:$pd_port" >/dev/null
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
  podman logs --tail 20 "$pd_name" >&2
  podman logs --tail 20 "$kv_name" >&2
  exit 1
fi
OXCRAWL_TEST_TIKV_PD="127.0.0.1:$pd_port" "$@"
