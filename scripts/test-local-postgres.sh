#!/usr/bin/env bash
# Disposable loopback PostgreSQL fixture. Never uses the application's DSN.
set -euo pipefail
fixture="core-contract-pg-$$-$(date +%s)"
cleanup() { podman rm -f --volumes "$fixture" >/dev/null 2>&1 || true; }
trap cleanup EXIT

podman run -d --name "$fixture" --memory 512m -p 127.0.0.1::5432 \
  -e POSTGRES_HOST_AUTH_METHOD=trust -e POSTGRES_DB=core_fixture \
  docker.io/library/postgres:17-alpine >/dev/null
ready=0
for _ in $(seq 1 30); do
  if podman exec "$fixture" pg_isready -h 127.0.0.1 -U postgres -d core_fixture >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 1
done
if [[ "$ready" != 1 ]]; then
  podman logs --tail 20 "$fixture" >&2
  exit 1
fi
address=$(podman port "$fixture" 5432/tcp)
export OXCRAWL_TEST_POSTGRES="host=127.0.0.1 port=${address##*:} user=postgres dbname=core_fixture"
if [[ $# == 0 ]]; then
  set -- cargo test --locked -p crawl4rs-control -p crawl4rs-server --lib
fi
"$@"
cargo test --locked -p crawl4rs-control --lib postgres_jobs::tests::concurrent_jobs_share_budget_and_deduplicate_pages -- --ignored --exact
cargo test --locked -p crawl4rs-control --lib ledger::tests::totals_add_and_delete_by_tenant -- --ignored --exact
