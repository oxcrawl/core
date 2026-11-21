#!/usr/bin/env bash
# Freeze production sources independently. Refuse to overwrite previous measurements.
set -euo pipefail
repo=$(git rev-parse --show-toplevel)
out=$(realpath -m "${1:?output directory}")
base=${2:-78f168e}
mkdir -p "$out"
for label in baseline candidate; do
    mkdir "$out/$label-src"
    git -C "$repo" archive "$base" | tar -x -C "$out/$label-src"
    mkdir -p "$out/$label-src/crates/bench/src/bin"
    cp "$repo/crates/bench/src/bin/live-worker.rs" "$out/$label-src/crates/bench/src/bin/"
done
paths=(
    crates/core/src/pipeline.rs
    crates/fetch-browser/src/cdp.rs
    crates/fetch-uring/src/completion_tests.rs
    crates/fetch-uring/src/dns.rs
    crates/fetch-uring/src/dns_ring.rs
    crates/fetch-uring/src/engine.rs
    crates/fetch-uring/src/h2.rs
    crates/html/src/process.rs
    crates/schedule/src/robots.rs
)
git -C "$repo" diff "$base" -- "${paths[@]}" > "$out/candidate.patch"
test -s "$out/candidate.patch"
for path in "${paths[@]}"; do
    cp "$repo/$path" "$out/candidate-src/$path"
    cmp "$repo/$path" "$out/candidate-src/$path"
done
for label in baseline candidate; do
    (cd "$out/$label-src" && CARGO_TARGET_DIR="$out/$label-build" \
        cargo build --release -j6 --locked -p crawl4rs-bench --bin live-worker)
done
if cmp -s "$out/baseline-build/release/live-worker" "$out/candidate-build/release/live-worker"; then
    echo "Identical binaries, refusing comparison" >&2
    exit 1
fi
git -C "$repo" rev-parse "$base" > "$out/baseline.commit"
(cd "$out" && sha256sum candidate.patch {baseline,candidate}-build/release/live-worker > binaries.sha256)
# Optional third snapshot for replaying the separately qualified DNS change.
if [[ ${3:-} == --with-dns-fix ]]; then
    cp -a "$out/candidate-src" "$out/optimized-src"
    dns=(crates/fetch-uring/src/dns.rs crates/fetch-uring/src/dns_ring.rs)
    git -C "$repo" diff "$base" -- "${dns[@]}" > "$out/optimized-dns.patch"
    test -s "$out/optimized-dns.patch"
    for path in "${dns[@]}"; do
        cp "$repo/$path" "$out/optimized-src/$path"
    done
    (cd "$out/optimized-src" && CARGO_TARGET_DIR="$out/optimized-build" \
        cargo build --release -j6 --locked -p crawl4rs-bench --bin live-worker)
    (cd "$out" && sha256sum optimized-dns.patch optimized-build/release/live-worker >> binaries.sha256)
fi
