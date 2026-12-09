#!/usr/bin/env bash
# Run PostgreSQL tests on a disposable fixture, or an explicitly supplied test database.
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
existing=false
if [[ ${1:-} == --existing ]]; then
  existing=true
  shift
fi

if [[ ${1:-} == --ci ]]; then
  if (( $# != 1 )); then
    printf '%s\n' 'Use --ci by itself to run the CI server tests.' >&2
    exit 2
  fi
  set -- python3 "$script_dir/run-selected-rust-tests.py" -p crawl4rs-server --lib --exact \
    service::crawl::tests::frontier_shutdown_joins_finished_and_cancelled_deliveries \
    service::crawl::tests::page_read_requires_full_markdown_and_can_omit_html_objects \
    service::crawl::tests::queued_publication_waits_for_all_bodies_and_can_retry \
    service::crawl::tests::result_reads_are_scoped_to_the_active_source_policy \
    service::crawl::tests::queued_policy_binding_is_checked_before_operation_execution \
    service::crawl::tests::synchronous_result_read_recovers_from_a_temporary_missing_body \
    service::crawl::tests::synchronous_result_timeout_keeps_the_id_for_a_later_committed_page \
    service::crawl::tests::trial_relay_is_single_delivery_and_removes_disconnected_waiters \
    service::crawl::tests::trial_wake_requires_fetch_role_and_keeps_a_notify_permit \
    tests::failed_claim_stops_pulling_until_a_bounded_retry_succeeds \
    tests::pending_pull_keeps_heartbeat_and_claim_refresh_running \
    tests::shutdown_collects_an_in_flight_pull_before_releasing_claims \
    tests::shutdown_does_not_scan_after_an_empty_hinted_pull \
    tests::shutdown_releases_claims_while_a_pull_is_pending \
    tests::stalled_epoch_reads_allow_pulls_and_shutdown
elif (( $# == 0 )); then
  set -- cargo test --locked -p crawl4rs-control -p crawl4rs-server --lib
fi

if [[ $existing == true ]]; then
  : "${OXCRAWL_TEST_POSTGRES:?--existing requires OXCRAWL_TEST_POSTGRES for a disposable test database}"
else
  source "$script_dir/fixtures/container.sh"
  fixture_init PostgreSQL
  password=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
  fixture_start database --memory 512m -p 127.0.0.1::5432 \
    -e "POSTGRES_PASSWORD=$password" -e POSTGRES_DB=core_fixture \
    docker.io/library/postgres:17-alpine@sha256:f9cf3e1f0066f0eb0c48707d864f0ac5941e9ff454a072077d97a4d278d07d73
  ready=false
  for (( attempt = 0; attempt < 30; attempt++ )); do
    if "$fixture_runtime" exec "$fixture_id" pg_isready -h 127.0.0.1 -U postgres -d core_fixture >/dev/null 2>&1; then
      ready=true
      break
    fi
    sleep 1
  done
  if [[ $ready != true ]]; then
    "$fixture_runtime" logs --tail 20 "$fixture_id" >&2
    exit 1
  fi
  address=$(fixture_loopback_address "$fixture_id" 5432)
  export OXCRAWL_TEST_POSTGRES="host=127.0.0.1 port=${address##*:} user=postgres dbname=core_fixture password=$password"
fi

"$@"
python3 "$script_dir/run-selected-rust-tests.py" -p crawl4rs-control --lib --ignored --exact \
  postgres_jobs::tests::concurrent_jobs_share_budget_and_deduplicate_pages \
  ledger::tests::totals_add_and_delete_by_tenant
