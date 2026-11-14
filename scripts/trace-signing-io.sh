#!/usr/bin/env bash
# Test fixture only. Verifies broker ingress payload syscalls, not upstream SDK internals.
set -euo pipefail
command -v strace >/dev/null
trace_dir=$(mktemp -d)
trap 'rm -rf "$trace_dir"' EXIT
strace -ff -yy -o "$trace_dir/trace" \
  -e trace=prctl,io_uring_setup,io_uring_enter,connect,accept,accept4,read,readv,write,writev,sendto,sendmsg,sendmmsg,recvfrom,recvmsg,recvmmsg,pread64,pwrite64 \
  cargo test --locked -p crawl4rs-fetch-uring --lib ingress::tests::ring_ingress_drains_timeouts_disconnects_and_shutdown -- --exact
python3 - "$trace_dir" <<'PY'
import pathlib,re,sys
traces=[p.read_text() for p in pathlib.Path(sys.argv[1]).glob('trace.*')]
if not any('io_uring_setup(' in trace for trace in traces):
    raise SystemExit('no actual ingress ring setup captured')
workers=[trace for trace in traces if 'PR_SET_NAME, "signer-ring"' in trace]
if len(workers)!=8:
    raise SystemExit(f'expected eight bounded ring threads, found {len(workers)}')
for trace in workers:
    if 'io_uring_enter(' not in trace:
        raise SystemExit('ingress worker did not execute the ring')
    entered = False
    for line in trace.splitlines():
        entered |= line.startswith('io_uring_enter(')
        # glibc pthread allocator initialization calls get_nprocs/read_sysfs_file
        # before entering our worker. Measured with strace -k. This exact startup
        # metadata read is not owned request/file payload work; allow no later read.
        if not entered and re.match(r'read\(\d+</sys/devices/system/cpu/online>,',line):
            continue
        if re.match(r'write\(\d+<\{eventfd-',line):
            continue  # Tokio reactor control wake-up, never request payload.
        if re.match(r'(connect|accept4?|readv?|writev?|sendto|sendmsg|sendmmsg|recvfrom|recvmsg|recvmmsg|pread64|pwrite64)\(',line):
            raise SystemExit(f'non-ring ingress payload syscall: {line}')
print('Signing ingress syscall verification passed on eight bounded ring threads; third-party transport internals remain excluded.')
PY
