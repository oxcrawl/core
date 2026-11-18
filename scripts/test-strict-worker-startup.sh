#!/usr/bin/env bash
# Run locally built worker images against disposable TiKV and an S3 response fixture.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

if [[ ${1:-} != --fixture ]]; then
    if [[ $# != 3 ]]; then
        echo "Usage: $0 LOCAL_WORKER_IMAGE LOCAL_BROWSER_IMAGE SECCOMP_BASELINE" >&2
        exit 2
    fi
    for image in "$1" "$2"; do
        podman image exists "$image" || { echo "Local image missing: $image" >&2; exit 1; }
    done
    exec bash scripts/test-regional-tikv.sh bash scripts/test-strict-worker-startup.sh --fixture "$@"
fi
shift
standard=$1
browser=$2
profile=$3
[[ ${OXCRAWL_TEST_TIKV_PD:-} =~ ^127\.0\.0\.1:[0-9]+$ ]] || {
    echo "A disposable loopback TiKV fixture is required" >&2
    exit 2
}
scratch=$(mktemp -d)
node=
stub_pid=
cleanup() {
    if [[ -n $node ]]; then podman rm --force --volumes "$node" >/dev/null 2>&1 || true; fi
    if [[ -n $stub_pid ]]; then
        kill "$stub_pid" 2>/dev/null || true
        wait "$stub_pid" 2>/dev/null || true
    fi
    rm -rf "$scratch"
}
trap cleanup EXIT
python3 deploy/aws/security/prepare_seccomp.py --baseline "$profile" --output "$scratch/seccomp.json"
python3 -u - > "$scratch/s3.log" <<'PY' &
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

class AbsentObject(BaseHTTPRequestHandler):
    def do_GET(self):
        body = b"<Error><Code>NoSuchKey</Code><Message>fixture object absent</Message></Error>"
        self.send_response(404)
        self.send_header("Content-Type", "application/xml")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

with ThreadingHTTPServer(("127.0.0.1", 0), AbsentObject) as server:
    print(server.server_address[1])
    server.serve_forever()
PY
stub_pid=$!
for _ in $(seq 1 30); do
    if [[ -s "$scratch/s3.log" ]]; then break; fi
    sleep 0.1
done
read -r s3_port < "$scratch/s3.log"
[[ $s3_port =~ ^[0-9]+$ ]]

for scenario in admit http browser; do
    image=$standard
    role=fetch
    worker_role=$scenario
    cpu=2
    memory=4g
    case "$scenario" in
        admit) role=admit; worker_role=http; cpu=1; memory=2g ;;
        browser) image=$browser; cpu=4; memory=8g ;;
    esac
    node="core-strict-$scenario-$$"
    port=$(python3 - <<'PY'
import socket
with socket.socket() as sock:
    sock.bind(("127.0.0.1", 0))
    print(sock.getsockname()[1])
PY
)
    signer=()
    if [[ $role == fetch ]]; then
        signer=(
            -e OXCRAWL_REQUEST_AUDIT_BUCKET=core-fixture
            -e OXCRAWL_SIGNER_URL=https://127.0.0.1:1/v1/sign
            -e OXCRAWL_SIGNER_TOKEN=isolated-fixture-token-unused-for-readiness-probe
            -e OXCRAWL_SIGNER_KEY_ID=fixture-ed25519
            -e OXCRAWL_SIGNER_IDENTITY=https://fixture.invalid/
            -e OXCRAWL_SIGNER_PUBLIC_KEY=11qYAYKxCrfVS/7TyWQHOg7hcvPapiMlrwIaaPcHURo=
        )
    fi
    podman run -d --pull=never --name "$node" --network host --read-only \
        --tmpfs /tmp:rw,size=256m --cap-drop=all --security-opt=no-new-privileges \
        --security-opt="seccomp=$scratch/seccomp.json" --cpus="$cpu" --memory="$memory" \
        --ulimit nofile=65536:65536 --ulimit memlock=8388608:8388608 \
        -e HOME=/tmp -e OXCRAWL_IO_POLICY=strict -e "OXCRAWL_ROLE=$role" \
        -e "OXCRAWL_WORKER_ROLE=$worker_role" -e OXCRAWL_CLUSTER_REGION=ap-northeast-1 \
        -e OXCRAWL_PARTITIONS=256 -e "OXCRAWL_TIKV_PD=$OXCRAWL_TEST_TIKV_PD" \
        -e "OXCRAWL_S3_ENDPOINT=http://127.0.0.1:$s3_port" \
        -e OXCRAWL_S3_BUCKET=core-fixture -e OXCRAWL_S3_REGION=ap-northeast-1 \
        -e AWS_ACCESS_KEY_ID=local-fixture -e AWS_SECRET_ACCESS_KEY=local-fixture \
        "${signer[@]}" --entrypoint oxcrawl-worker "$image" serve --bind "127.0.0.1:$port" >/dev/null

    ready="http://127.0.0.1:$port/ready"
    for _ in $(seq 1 40); do
        if curl --fail --silent --max-time 2 "$ready" >/dev/null; then break; fi
        if [[ $(podman inspect "$node" --format '{{.State.Running}}') != true ]]; then break; fi
        sleep 0.25
    done
    if ! podman exec "$node" oxcrawl-worker health --url "$ready"; then
        podman logs "$node" >&2
        exit 1
    fi
    podman kill --signal TERM "$node" >/dev/null
    if [[ $(timeout 60 podman wait "$node") != 0 ]]; then
        podman logs "$node" >&2
        exit 1
    fi
    podman rm --volumes "$node" >/dev/null
    node=
    echo "Strict $scenario startup, readiness and SIGTERM passed."
done
