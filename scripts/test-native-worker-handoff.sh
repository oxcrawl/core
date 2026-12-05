#!/usr/bin/env bash
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
fixtures="$root/scripts/fixtures/worker-handoff"
roundtrip="$fixtures/core-roundtrip.py"
if [[ ${1:-} != --fixture ]]; then
    if [[ $# != 3 || ! -x $1 || ! $2 =~ ^(http|browser)$ ]]; then
        echo "Usage: $0 WORKER_BINARY http|browser HTTPS_FIXTURE_URL" >&2
        exit 2
    fi
    python3 "$roundtrip" --check-url "$3"
    exec bash "$root/scripts/test-regional-tikv.sh" bash "$0" --fixture "$(realpath "$1")" "$2" "$3"
fi
shift
worker=$1
lane=$2
fixture_url=$3
[[ ${OXCRAWL_TEST_TIKV_PD:-} =~ ^127\.0\.0\.1:[0-9]+$ ]] || exit 2
read -r admit_port old_port new_port < <(python3 - <<'PORTS'
import socket
sockets = [socket.socket() for _ in range(3)]
for sock in sockets:
    sock.bind(("127.0.0.1", 0))
print(*(sock.getsockname()[1] for sock in sockets))
PORTS
)
scratch=$(mktemp -d)
nodes=()
store_pid=
signer_pid=
cleanup() {
    local status=$? pid
    if (( status != 0 )); then
        for log in "$scratch"/admit.log "$scratch"/fetch-0.log "$scratch"/fetch-1.log "$scratch"/signer.log; do
            if [[ -f $log ]]; then tail -15 "$log" >&2; fi
        done
    fi
    for pid in "${nodes[@]}" "$signer_pid" "$store_pid"; do
        if [[ -n $pid ]]; then kill "$pid" 2>/dev/null || true; fi
    done
    for pid in "${nodes[@]}" "$signer_pid" "$store_pid"; do
        if [[ -n $pid ]]; then wait "$pid" 2>/dev/null || true; fi
    done
    rm -r -- "$scratch"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
python3 "$fixtures"/core-test-fixture.py > "$scratch/port" &
store_pid=$!
for attempt in {1..40}; do
    if [[ -s $scratch/port ]]; then break; fi
    sleep .1
done
test -s "$scratch/port"
read -r store_port < "$scratch/port"
token=$(python3 -c 'import secrets; print(secrets.token_hex(24))')
keydir="$scratch/keys"
install -d -m 0700 "$keydir"
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -noenc -days 1 -subj /CN=core-handoff-fixture-ca -addext basicConstraints=critical,CA:TRUE -keyout "$keydir/ca.key" -out "$keydir/ca.pem" 2>/dev/null
for leaf in server client; do
    openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -noenc -subj "/CN=$leaf" -keyout "$keydir/$leaf.key" -out "$keydir/$leaf.csr" 2>/dev/null
    case "$leaf" in
        server) printf '%s\n' 'extendedKeyUsage=serverAuth' 'subjectAltName=IP:127.0.0.1' ;;
        client) printf '%s\n' 'extendedKeyUsage=clientAuth' ;;
    esac > "$keydir/$leaf.ext"
    openssl x509 -req -in "$keydir/$leaf.csr" -CA "$keydir/ca.pem" -CAkey "$keydir/ca.key" -CAcreateserial -days 1 -extfile "$keydir/$leaf.ext" -out "$keydir/$leaf.pem" 2>/dev/null
done
openssl genpkey -algorithm ED25519 -out "$keydir/signing.pem"
signer_token=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
FIXTURE_HANDOFF="$scratch" FIXTURE_KEYS="$keydir" FIXTURE_SIGNER_TOKEN="$signer_token" python3 "$fixtures"/core-test-signer.py > "$scratch/signer.log" &
signer_pid=$!
for attempt in {1..40}; do
    if [[ -s $scratch/signer.log ]]; then break; fi
    sleep .1
done
test -s "$scratch/signer.log"
read -r signer_port < "$scratch/signer.log"
signer_public=$(openssl pkey -in "$keydir/signing.pem" -pubout -outform DER | tail -c 32 | base64 -w 0)
signer_ca=$(openssl x509 -in "$keydir/ca.pem" -outform DER | base64 -w 0)
client_cert=$(openssl x509 -in "$keydir/client.pem" -outform DER | base64 -w 0)
client_key=$(openssl pkcs8 -topk8 -nocrypt -in "$keydir/client.key" -outform DER | base64 -w 0)

for scenario in admit fetch-0 fetch-1; do
    role=fetch
    case $scenario in
        admit) role=admit; port=$admit_port ;;
        fetch-0) port=$old_port ;;
        fetch-1) port=$new_port ;;
    esac
    signer=()
    if [[ $role == fetch ]]; then
        signer=(
            OXCRAWL_REQUEST_SIGNING_REQUIRED=1
            OXCRAWL_SIGNER_MTLS_REQUIRED=1
            "OXCRAWL_SIGNER_URL=https://127.0.0.1:$signer_port/v1/sign"
            "OXCRAWL_SIGNER_TOKEN=$signer_token"
            OXCRAWL_SIGNER_KEY_ID=fixture-ed25519
            OXCRAWL_SIGNER_IDENTITY=https://fixture.invalid/
            "OXCRAWL_SIGNER_PUBLIC_KEY=$signer_public"
            "OXCRAWL_SIGNER_CA_DER=$signer_ca"
            "OXCRAWL_SIGNER_CLIENT_CERT_DER=$client_cert"
            "OXCRAWL_SIGNER_CLIENT_KEY_DER=$client_key"
            OXCRAWL_ORIGIN_RPS_MILLI=500
            OXCRAWL_REQUEST_AUDIT_BUCKET=core-fixture
        )
    fi
    standby=0
    [[ $scenario != fetch-1 ]] || standby=1
    env -i PATH="$PATH" OXCRAWL_IO_POLICY=strict OXCRAWL_ROLE="$role" \
        OXCRAWL_CHROME_NO_SANDBOX="${OXCRAWL_CHROME_NO_SANDBOX:-0}" OXCRAWL_WORKER_ROLE="$lane" OXCRAWL_FETCH_STANDBY="$standby" \
        OXCRAWL_INTERNAL_TOKEN="$token" OXCRAWL_CLUSTER_REGION=ap-northeast-1 \
        OXCRAWL_PARTITIONS=256 OXCRAWL_TIKV_PD="$OXCRAWL_TEST_TIKV_PD" \
        OXCRAWL_S3_ENDPOINT="http://127.0.0.1:$store_port" OXCRAWL_S3_BUCKET=core-fixture \
        OXCRAWL_S3_REGION=ap-northeast-1 AWS_ACCESS_KEY_ID=local-fixture AWS_SECRET_ACCESS_KEY=local-fixture \
        "${signer[@]}" "$worker" serve --bind "127.0.0.1:$port" \
        >"$scratch/$scenario.log" 2>&1 &
    node=$!
    nodes+=("$node")
    ready=0
    for attempt in {1..30}; do
        if curl -fsS --noproxy '*' --max-time 2 "http://127.0.0.1:$port/ready" >/dev/null 2>&1; then ready=1; break; fi
        if ! kill -0 "$node" 2>/dev/null; then break; fi
        sleep .25
    done
    if [[ $ready != 1 ]]; then tail -15 "$scratch/$scenario.log" >&2; exit 1; fi
    printf '%s ready\n' "$scenario"
done
python3 "$roundtrip" "$lane" "$admit_port" "$token" "${nodes[1]}" "${nodes[2]}" "$scratch" "$fixture_url"
wait "${nodes[1]}"

grep -Ec "^/v1/sign(-v3)?$" "$scratch/signer.log" | grep -Eq "^[2-9][0-9]*$|^1[0-9]+$"
