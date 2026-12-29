#!/bin/sh
set -eu
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04
export DEBIAN_FRONTEND=noninteractive

# Official Chrome for Testing builds are permanently retained by version in GCS
# for both linux64 (amd64) and linux-arm64 (arm64).
version=161.0.8219.4
archive="https://storage.googleapis.com/chrome-for-testing-public/${version}"
arch=$(dpkg --print-architecture)
case "$arch" in
    amd64)
        platform=linux64
        bundle=chrome-linux64
        sha256=bab3d35844e4db61a3393fef2347fb6c8f41d2e8a5eaafb2aa87e4696684d859
        ;;
    arm64)
        platform=linux-arm64
        bundle=chrome-linux-arm64
        sha256=bf01cb7c4e50570e919d53017cd5f546c65879fe7c68ff84698ef836b2944174
        ;;
    *) printf 'Unsupported Chromium architecture %s\n' "$arch" >&2; exit 1 ;;
esac

apt-get install -y --no-install-recommends \
    libasound2t64 \
    libatk-bridge2.0-0t64 \
    libatk1.0-0t64 \
    libatspi2.0-0t64 \
    libcairo2 \
    libcups2t64 \
    libdbus-1-3 \
    libdrm2 \
    libexpat1 \
    libfontconfig1 \
    libgbm1 \
    libglib2.0-0t64 \
    libnspr4 \
    libnss3 \
    libpango-1.0-0 \
    libx11-6 \
    libxcb1 \
    libxcomposite1 \
    libxdamage1 \
    libxext6 \
    libxfixes3 \
    libxkbcommon0 \
    libxrandr2 \
    unzip

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
cd "$work"
zipfile="${bundle}.zip"
curl -fsSL --retry 3 "${archive}/${platform}/${zipfile}" -o "$zipfile"
printf '%s  %s\n' "$sha256" "$zipfile" | sha256sum -c -
rm -rf /opt/chromium
mkdir -p /opt/chromium
unzip -q "$zipfile" -d /opt/chromium
chmod 0755 "/opt/chromium/${bundle}/chrome"
printf '%s\n' '#!/bin/sh' "exec /opt/chromium/${bundle}/chrome --no-sandbox \"\$@\"" > /usr/local/bin/chromium
chmod 0755 /usr/local/bin/chromium
