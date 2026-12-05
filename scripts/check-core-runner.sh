#!/usr/bin/env bash
set -euo pipefail

if [[ $(uname -s) != Linux || $(uname -m) != x86_64 ]]; then
  printf 'The Core runner requires x86_64 Linux.\n' >&2
  exit 1
fi
. /etc/os-release
if [[ "$ID:$VERSION_ID" != ubuntu:26.04 ]]; then
  printf 'The Core runner requires Ubuntu 26.04.\n' >&2
  exit 1
fi

if [[ ! -r /proc/sys/kernel/io_uring_disabled || $(< /proc/sys/kernel/io_uring_disabled) != 0 ]]; then
  printf 'The Core runner requires kernel.io_uring_disabled=0.\n' >&2
  exit 1
fi

for tool in python3.14 rustc podman strace; do
  if ! command -v "$tool" >/dev/null; then
    printf 'Missing Core runner tool: %s\n' "$tool" >&2
    exit 1
  fi
done

rust_channel=$(python3.14 -c 'import tomllib; print(tomllib.load(open("rust-toolchain.toml", "rb"))["toolchain"]["channel"])')
rust_version=$(rustc --version)
if [[ "$rust_version" != "rustc $rust_channel "* ]]; then
  printf 'Expected Rust %s from rust-toolchain.toml, found %s.\n' "$rust_channel" "$rust_version" >&2
  exit 1
fi

printf '%s\n' "$rust_channel"
