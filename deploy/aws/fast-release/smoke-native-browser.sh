#!/usr/bin/env bash
set -euo pipefail
if [[ $# != 1 || ! $1 =~ ^[0-9a-f]{40}$ ]]; then
  echo "Usage: $0 CORE_COMMIT_SHA" >&2
  exit 2
fi
commit=$1
core=/opt/oxcrawl/core
binary="$core/releases/$commit/oxcrawl-worker"
test -x "$binary"

# Resolve the native service's running root, using the slot to get its host path.
# The process view can report "/" even when its root is the pinned runtime.
root=
for slot in blue green; do
    unit="oxcrawl-native-browser@browser-$slot.service"
    pid=$(systemctl show -p MainPID --value "$unit")
    [[ $pid =~ ^[0-9]+$ ]] || { echo "Invalid MainPID for $unit" >&2; exit 1; }
    if [[ $pid == 0 ]]; then continue; fi

    slot_root=$(systemctl show -p RootDirectory --value "$unit")
    if [[ $slot_root != "$core/browser-slots/browser-$slot" ]]; then
        echo "Unexpected root directory for $unit: $slot_root" >&2
        exit 1
    fi
    runtime=$(readlink -e -- "$slot_root")
    if [[ ${runtime%/*} != "$core/browser-runtime" || ! ${runtime##*/} =~ ^[0-9a-f]{64}$ ||
          ! /proc/$pid/root -ef $runtime ]]; then
        echo "Running Chromium root does not match the pinned runtime for $unit" >&2
        exit 1
    fi
    if [[ -n $root && $root != "$runtime" ]]; then
        echo "Native Browser slots use different runtimes. Retry after the rollout." >&2
        exit 1
    fi
    root=$runtime
done
if [[ -z $root ]]; then
    echo "No running native Browser slot found" >&2
    exit 1
fi
output=$(systemd-run --quiet --wait --collect --pipe \
    --property="RootDirectory=$root" --property="BindReadOnlyPaths=$binary:/usr/local/bin/oxcrawl-worker" --property=MountAPIVFS=yes \
    --property=DynamicUser=yes --property=PrivateNetwork=yes --property=PrivateTmp=yes \
    --property=NoNewPrivileges=yes --property=ProtectSystem=strict --property=LimitMEMLOCK=8M \
    --property=RuntimeMaxSec=40 --setenv=HOME=/tmp --setenv=OXCRAWL_ROLE=fetch \
    --setenv=OXCRAWL_IO_POLICY=strict --setenv=OXCRAWL_WORKER_ROLE=browser --setenv=OXCRAWL_CHROME_NO_SANDBOX=1 \
    --setenv=PATH=/usr/local/bin:/usr/bin:/bin /bin/sh -eu -c '
        . /etc/os-release
        if [ "$ID:$VERSION_ID" != ubuntu:26.04 ]; then
            printf "Native Browser staging requires an Ubuntu 26.04 runtime.\n" >&2
            exit 1
        fi
        exec /usr/local/bin/oxcrawl-worker probe-io
    ')
printf '%s\n' "$output"
python3 -c 'import json,sys; result=json.loads(sys.argv[1].splitlines()[-1]); assert all(result.get(k) is True for k in ("browser_startup_probed","worker_ingress_roundtrip","strict_process_ready"))' "$output"
printf 'Native Browser probe passed with runtime %s and Core %s\n' "${root##*/}" "$commit"
