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
  -e trace=prctl,io_uring_setup,io_uring_enter,socket,bind,listen,accept,accept4,connect,read,readv,write,writev,sendto,sendmsg,sendmmsg,recvfrom,recvmsg,recvmmsg,sendfile,splice \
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
workers = [
    trace.read_text()
    for trace in root.glob("trace.*")
    if 'PR_SET_NAME, "fetch-http-ring"' in trace.read_text()
]
if len(workers) != 1 or "io_uring_enter(" not in workers[0]:
    raise SystemExit("expected one HTTP ingress reactor using io_uring")
direct_socket = re.compile(r"^(socket|bind|listen|accept4?|connect|send\w*|recv\w*|splice)\(")
fd_io = re.compile(r"^(readv?|writev?)\(\d+<TCP")
for line in workers[0].splitlines():
    if direct_socket.match(line) or fd_io.match(line):
        raise SystemExit(f"non-ring socket operation in worker ingress: {line}")
print("Worker HTTP ingress probe and scoped syscall trace passed.")
PY
