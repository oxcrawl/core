#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 1 || ! $1 =~ ^[0-9a-f]{40}$ ]]; then
  echo "Usage: $0 CORE_COMMIT_SHA" >&2
  exit 2
fi
commit=$1
id=$(docker ps -q --filter label=com.amazonaws.ecs.container-name=browser)
test -n "$id"
image=$(docker inspect --format '{{.Image}}' "$id")
[[ $image =~ ^sha256:[0-9a-f]{64}$ ]]
binary="/opt/oxcrawl/core/releases/$commit/oxcrawl-worker"
test -x "$binary"
runtimes=/opt/oxcrawl/core/browser-runtime
runtime="$runtimes/${image#sha256:}"
install -d -m 0755 "$runtimes"
exec 9>"$runtimes/.lock"
flock -w 30 9
temp=
container=
cleanup() {
    if [[ -n $container ]]; then docker rm "$container" >/dev/null 2>&1 || true; fi
    if [[ -n $temp && -d $temp ]]; then rm -r "$temp"; fi
}
trap cleanup EXIT
if [[ -d $runtime ]]; then
    root=$runtime
    echo "Reusing Chromium runtime $image"
else
    temp=$(mktemp -d "$runtimes/.incoming.XXXXXXXX")
    root=$temp
    container=$(docker create --network none "$image")
    docker export "$container" | tar -xf - -C "$root"
    printf '%s\n' 'nameserver 127.0.0.1' > "$root/etc/resolv.conf.fixture"
    mv -T "$root/etc/resolv.conf.fixture" "$root/etc/resolv.conf"
    # The runtime never carries an active Core executable of its own.
    install -m 0644 /dev/null "$root/usr/local/bin/oxcrawl-worker.placeholder"
    mv -T "$root/usr/local/bin/oxcrawl-worker.placeholder" "$root/usr/local/bin/oxcrawl-worker"
    chmod 0755 "$root"
fi
output=$(systemd-run --quiet --wait --collect --pipe \
    --property="RootDirectory=$root" --property="BindReadOnlyPaths=$binary:/usr/local/bin/oxcrawl-worker" --property=MountAPIVFS=yes \
    --property=DynamicUser=yes --property=PrivateNetwork=yes --property=PrivateTmp=yes \
    --property=NoNewPrivileges=yes --property=ProtectSystem=strict --property=LimitMEMLOCK=8M \
    --property=RuntimeMaxSec=40 --setenv=HOME=/tmp --setenv=OXCRAWL_ROLE=fetch \
    --setenv=OXCRAWL_WORKER_ROLE=browser --setenv=OXCRAWL_CHROME_NO_SANDBOX=1 \
    --setenv=PATH=/usr/local/bin:/usr/bin:/bin /usr/local/bin/oxcrawl-worker probe-io)
printf '%s\n' "$output"
python3 -c 'import json,sys; result=json.loads(sys.argv[1].splitlines()[-1]); assert all(result.get(k) is True for k in ("browser_startup_probed","worker_ingress_roundtrip","strict_process_ready"))' "$output"
if [[ -n $temp ]]; then
    mv -T "$temp" "$runtime"
    temp=
    echo "Prepared Chromium runtime $image"
fi
printf 'Native Browser probe passed with runtime image %s and Core %s\n' "$image" "$commit"
