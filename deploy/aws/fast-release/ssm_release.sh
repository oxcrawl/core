#!/usr/bin/env bash
set -euo pipefail
action="$1"
digest="$2"
[[ "$digest" =~ ^[a-f0-9]{64}$ ]]
controller=/usr/local/libexec/crawl4rs/host_release.py
case "$action" in
    prepare)
        bucket=$(cat /etc/crawl4rs/stack-release-bucket)
        [[ "$bucket" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]]
        manifest=$(mktemp /run/crawl4rs-manifest.XXXXXXXX)
        trap 'unlink -- "$manifest"' EXIT
        aws s3api get-object --region ap-northeast-1 --bucket "$bucket" \
            --key "stack-release/$digest.json" --range 'bytes=0-16384' "$manifest" >/dev/null
        python3 "$controller" prepare --release "$digest" --manifest "$manifest"
        ;;
    activate|confirm|rollback)
        exec python3 "$controller" "$action" --release "$digest"
        ;;
    *) exit 2 ;;
esac
