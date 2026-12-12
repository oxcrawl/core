#!/bin/sh
set -eu
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04
export DEBIAN_FRONTEND=noninteractive

# xtradeb publishes native Chromium packages built for Ubuntu Resolute.
version=156.0.8078.129-1xtradeb1.2604.1
archive=https://ppa.launchpadcontent.net/xtradeb/apps/ubuntu/pool/main/c/chromium
arch=$(dpkg --print-architecture)
case "$arch" in
    amd64)
        chromium_hash=39454b83c269bca832e0b744375ca6025203d052afc2f4d7c579ada625bbaff9
        common_hash=8f98aced490e367fe5bd6e58cdaef7d81547354f60f047ba8994a4cc8f6b366b
        ;;
    arm64)
        chromium_hash=f25e9f857f528be6447f617b9a136150d754e193c28cdd0f9b30590bb0c9a292
        common_hash=060231804cccd8e1f43128562bbe088b93706ac4264399c2fb113aefad882246
        ;;
    *) printf 'Unsupported Chromium architecture %s\n' "$arch" >&2; exit 1 ;;
esac

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
chromium="chromium_${version}_${arch}.deb"
common="chromium-common_${version}_${arch}.deb"
# Launchpad can reset HTTP/2 streams during large package downloads.
curl --http1.1 -fsSL --retry 3 "$archive/$chromium" -o "$chromium"
curl --http1.1 -fsSL --retry 3 "$archive/$common" -o "$common"
printf '%s  %s\n' "$chromium_hash" "$chromium" "$common_hash" "$common" | sha256sum -c -
apt-get install -y --no-install-recommends "./$chromium" "./$common"
printf '%s\n' '#!/bin/sh' 'exec /usr/bin/chromium --no-sandbox "$@"' > /usr/local/bin/chromium
chmod 0755 /usr/local/bin/chromium
