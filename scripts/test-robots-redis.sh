#!/usr/bin/env bash
# Cross-replica robots cache test with a disposable Redis fixture.
set -euo pipefail
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
cd -- "$script_dir/.."

if (( $# == 1 )) && [[ $1 == --existing ]]; then
  : "${OXCRAWL_TEST_ROBOTS_REDIS_URL:?--existing requires OXCRAWL_TEST_ROBOTS_REDIS_URL for a disposable test database}"
elif (( $# == 0 )); then
  source "$script_dir/fixtures/container.sh"
  fixture_init Redis
  password=$(python3 -c 'import secrets; print(secrets.token_hex(16))')
  fixture_start database --memory 128m -p 127.0.0.1::6379 \
    docker.io/library/redis:7.4-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe \
    redis-server --requirepass "$password" --save '' --appendonly no
  ready=false
  for (( attempt = 0; attempt < 30; attempt++ )); do
    if reply=$("$fixture_runtime" exec -e "REDISCLI_AUTH=$password" "$fixture_id" redis-cli --raw PING 2>/dev/null) \
      && [[ $reply == PONG ]]; then
      ready=true
      break
    fi
    sleep 1
  done
  if [[ $ready != true ]]; then
    "$fixture_runtime" logs --tail 20 "$fixture_id" >&2
    exit 1
  fi
  address=$(fixture_loopback_address "$fixture_id" 6379)
  export OXCRAWL_TEST_ROBOTS_REDIS_URL="redis://:$password@$address/0"
else
  printf 'Usage: bash scripts/test-robots-redis.sh [--existing]\n' >&2
  exit 2
fi

python3 "$script_dir/run-selected-rust-tests.py" -p crawl4rs-schedule --lib --ignored --exact \
  robots::body::tests::public_verified_policy_is_shared_with_original_expiry
