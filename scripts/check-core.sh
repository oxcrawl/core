#!/usr/bin/env bash
# Contributor checks shared with GitHub CI. These use local or injected fixtures.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."

if (( $# > 1 )); then
  printf 'Usage: bash scripts/check-core.sh [baseline-ref]\n' >&2
  exit 2
fi
io_check=(--strict)
if [[ -e .git || -L .git ]]; then
  baseline=$(git rev-parse --verify --end-of-options "${1:-HEAD}^{commit}")
  io_check+=(--baseline-ref "$baseline")
elif (( $# != 0 )); then
  printf '%s\n' 'A baseline commit requires a Git checkout of Core.' >&2
  exit 2
fi

printf '\nChecking published identifiers\n'
python3 scripts/test-public-identifiers.py
python3 scripts/check-public-identifiers.py

printf '\nChecking container build toolchains\n'
rust_channel=$(sed -nE 's/^[[:space:]]*channel[[:space:]]*=[[:space:]]*"([^"]+)"[[:space:]]*(#.*)?$/\1/p' rust-toolchain.toml)
if [[ ! $rust_channel =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
  printf '%s\n' 'rust-toolchain.toml must specify a pinned Rust version.' >&2
  exit 1
fi
for dockerfile in Dockerfile Dockerfile.browser; do
  if ! grep -Fxq 'ARG CORE_BUILD_IMAGE=ubuntu:26.04' "$dockerfile" \
    || ! grep -Fxq 'FROM ${CORE_BUILD_IMAGE}' "$dockerfile"; then
    printf '%s must default to Ubuntu 26.04 for its build and runtime stages.\n' "$dockerfile" >&2
    exit 1
  fi
done
if ! grep -Fxq 'FROM ${CORE_BUILD_IMAGE} AS toolchain' Dockerfile \
  || ! grep -Fxq 'FROM toolchain AS build' Dockerfile \
  || ! grep -Fxq 'FROM ${CORE_BUILD_IMAGE} AS build' Dockerfile.browser; then
  printf '%s\n' 'Both container build stages must inherit the configured Rust build image.' >&2
  exit 1
fi

printf '\nChecking production I/O and dependencies\n'
python3 scripts/test-io-contract.py
python3 scripts/test-prepare-seccomp.py
python3 scripts/check-io-contract.py "${io_check[@]}"
python3 scripts/test-production-deps.py
python3 scripts/check-production-deps.py
python3 scripts/test-container-fixtures.py
python3 scripts/test-rust-test-selection.py
python3 scripts/test-native-bundle.py
python3 scripts/test-native-abi.py

printf '\nChecking formatting and linting\n'
cargo fmt --all -- --check
cargo clippy --workspace --locked --all-targets --all-features -- -D warnings
cargo clippy --locked -p oxcrawl-control --no-default-features --all-targets -- -D warnings
for features in tikv s3 local postgres-test-fixtures; do
  cargo clippy --locked -p oxcrawl-control --no-default-features --all-targets --features "$features" -- -D warnings
done

printf '\nChecking API documentation\n'
RUSTDOCFLAGS="${RUSTDOCFLAGS:+$RUSTDOCFLAGS }-D warnings" cargo doc --workspace --locked --no-deps
cargo test --workspace --locked --doc

printf '\nTesting with local or injected fixtures\n'
cargo test --locked --lib \
  -p oxcrawl-billing -p oxcrawl-core -p oxcrawl-extract -p oxcrawl-html -p oxcrawl-schedule -p oxcrawl-simd
cargo test --locked -p oxcrawl-wire --lib
python3 scripts/run-selected-rust-tests.py -p oxcrawl-fetch-uring --lib http1::tests:: h2::tests::
python3 scripts/run-selected-rust-tests.py -p oxcrawl-control --lib \
  frontier::tests:: tikv::store::tests:: tikv::projections::tests:: tikv::public_archive::tests:: s3::tests:: local_postgres::tests::
python3 scripts/run-selected-rust-tests.py -p oxcrawl-server --lib \
  departure_board::tests:: lane_wake::tests:: service::discovery::tests:: service::fenced_write::tests:: service::page_bodies::tests:: \
  service::page_list::tests:: service::result_wait::tests:: service::trial::tests:: internal::response_tests::
cargo test --locked -p oxcrawl --lib --test batch_stream --test adaptive
cargo test --locked -p oxcrawl-cli --test startup
cargo test --locked -p oxcrawl-bench --bin oxcrawl-biglocal
