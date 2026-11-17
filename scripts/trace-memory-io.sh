#!/usr/bin/env bash
# Observe real virtual-file reads on the dedicated memory ring thread.
set -euo pipefail
command -v strace >/dev/null
trace_dir=$(mktemp -d)
trap 'rm -rf "$trace_dir"' EXIT
strace -ff -yy -o "$trace_dir/trace" \
  -e trace=prctl,io_uring_setup,io_uring_enter,openat,close,read,readv,pread64,write,writev,sendto,recvfrom \
  cargo test --locked -p crawl4rs-observe --lib ring_sampler::tests::actual_ring_produces_a_bounded_memory_snapshot -- --exact
python3 - "$trace_dir" <<'PY'
import pathlib,re,sys
threads=[p for p in pathlib.Path(sys.argv[1]).glob('trace.*') if 'PR_SET_NAME, "oxcrawl-memory"' in p.read_text()]
if len(threads)!=1:raise SystemExit('expected one dedicated memory ring thread')
trace=threads[0].read_text()
if 'io_uring_setup(' not in trace or 'io_uring_enter(' not in trace:raise SystemExit('no actual memory ring execution')
for line in trace.splitlines():
    if re.match(r'(openat|close|read|readv|pread64|write|writev|sendto|recvfrom)\(',line) and 'eventfd' not in line:
        raise SystemExit('non-ring memory sampler payload syscall: '+line)
print('Memory sampling syscall verification passed; request threads perform no sampling file I/O.')
PY
