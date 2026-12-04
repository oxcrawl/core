#!/usr/bin/env bash
# Exercises the actual worker probe binary with a loopback HTTP round trip.
set -euo pipefail
command -v strace >/dev/null
trace_dir=$(mktemp -d)
trap 'rm -rf "$trace_dir"' EXIT
if [[ $# == 0 ]]; then
  cargo build --locked -p crawl4rs-cli
  set -- "${CARGO_TARGET_DIR:-target}/debug/oxcrawl-worker"
fi
OXCRAWL_ROLE=fetch OXCRAWL_WORKER_ROLE=http OXCRAWL_IO_POLICY=strict \
  strace -ff -yy -o "$trace_dir/trace" \
  -e trace=%network,prctl,io_uring_setup,io_uring_enter,read,readv,pread64,preadv,preadv2,write,writev,pwrite64,pwritev,pwritev2,sendfile,splice,tee,copy_file_range \
  "$1" probe-io > "$trace_dir/probe.json"
python3 - "$trace_dir" <<'PY'
import json
from pathlib import Path
import re
import sys

root = Path(sys.argv[1])
probe = json.loads((root / "probe.json").read_text())
if not (probe["worker_ingress_roundtrip"] and probe["strict_process_ready"]):
    raise SystemExit("worker ingress probe did not verify the strict round trip")
workers = []
for path in root.glob("trace.*"):
    trace = path.read_text()
    if 'PR_SET_NAME, "fetch-http-ring"' in trace:
        workers.append(trace)
if len(workers) != 1:
    raise SystemExit("expected one HTTP ingress reactor")

trace = workers[0]
# The caller creates the ring before handing it to the reactor thread.
if not re.search(r"^io_uring_enter\(.*\)\s+= [1-9]\d*\b", trace, re.MULTILINE):
    raise SystemExit("HTTP ingress reactor did not submit any ring operations")

direct_socket = re.compile(
    r"^(socket(?:pair|call)?|bind|listen|accept4?|connect|shutdown|"
    r"(?:get|set)sockopt|getsockname|getpeername|send(?:to|msg|mmsg)?|recv(?:from|msg|mmsg)?)\("
)
fd_io = re.compile(r"^(?:p?read(?:64|v2?)?|p?write(?:64|v2?)?|sendfile|splice|tee|copy_file_range)\(")
tcp_fd = re.compile(r"\b\d+<TCP(?:v6)?:\[")
for line in trace.splitlines():
    if direct_socket.match(line) or (fd_io.match(line) and tcp_fd.search(line)):
        raise SystemExit(f"non-ring socket operation in worker ingress: {line}")
print("Worker HTTP ingress probe and scoped syscall trace passed.")
PY
