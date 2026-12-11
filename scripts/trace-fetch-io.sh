#!/usr/bin/env bash
# Verify literal-address HTTP fetch payloads on ring threads. This does not
# certify DNS, ingress, CDP, control-plane clients or the entire process.
set -euo pipefail
command -v strace >/dev/null
trace_dir=$(mktemp -d)
trap 'rm -rf "$trace_dir"' EXIT
if (( $# == 1 )); then
  probe=("$1" tests::http1_content_length --exact)
elif (( $# == 0 )); then
  probe=(cargo test --locked -p crawl4rs-fetch-uring --lib tests::http1_content_length -- --exact)
else
  echo "Usage: $0 [FETCH_URING_TEST_BINARY]" >&2
  exit 2
fi
strace -ff -yy -o "$trace_dir/trace" \
  -e trace=prctl,io_uring_setup,io_uring_enter,connect,accept,accept4,read,readv,write,writev,sendto,sendmsg,sendmmsg,recvfrom,recvmsg,recvmmsg,pread64,pwrite64 \
  "${probe[@]}"
python3 - "$trace_dir" <<'PY'
import pathlib, re, sys
files = [p for p in pathlib.Path(sys.argv[1]).glob('trace.*') if any(name in p.read_text() for name in ['PR_SET_NAME, "crawl4rs-uring-', 'PR_SET_NAME, "crawl4rs-dns-'])]
if not files:
    raise SystemExit('no named io_uring shard trace found')
for path in files:
    trace = path.read_text()
    if 'io_uring_setup(' not in trace or 'io_uring_enter(' not in trace:
        raise SystemExit(f'{path.name}: no actual ring execution')
    for line in trace.splitlines():
        if re.match(r'(connect|accept4?|readv?|writev?|sendto|sendmsg|sendmmsg|recvfrom|recvmsg|recvmmsg|pread64|pwrite64)\(', line):
            if 'eventfd' in line:
                continue  # Control wake-up, never request payload.
            raise SystemExit(f'{path.name}: non-ring payload syscall: {line}')
print(f'Fetch ring syscall verification passed on {len(files)} shard(s); scope excludes other transports.')
PY
