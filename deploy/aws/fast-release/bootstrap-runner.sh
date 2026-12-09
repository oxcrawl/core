#!/bin/bash
set -euo pipefail


. /etc/os-release
if [[ "${ID:-}:${VERSION_ID:-}" != ubuntu:26.04 ]]; then
  printf 'Ubuntu 26.04 LTS is required. Found %s.\n' "${PRETTY_NAME:-unknown}" >&2
  exit 1
fi

release=$(uname -r)
if [[ $(uname -s) != Linux || $(uname -m) != x86_64 || ! $release =~ ^7\.0\.[0-9]+- ]]; then
  printf 'Ubuntu 26.04 production hosts require x86_64 Linux 7.0. Found %s.\n' "$release" >&2
  exit 1
fi
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y --no-install-recommends git jq podman gcc g++ make cmake \
    clang libclang-dev libssl-dev pkg-config tar gzip libicu-dev liblttng-ust1t64 \
    uidmap fuse-overlayfs passt slirp4netns nftables unzip dbus-user-session awscli curl
if command -v snap >/dev/null && snap list amazon-ssm-agent >/dev/null 2>&1; then
    snap start --enable amazon-ssm-agent
fi

cat > /etc/oxcrawl-runner-firewall.nft <<'NFT'
table inet oxcrawl_runner {
    chain output {
        type filter hook output priority filter; policy accept;
        ip daddr 169.254.169.254 meta skuid != 0 reject
    }
}
NFT
cat > /etc/systemd/system/oxcrawl-runner-firewall.service <<'UNIT'
[Unit]
Description=Protect EC2 instance metadata from build jobs
Before=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/sbin/nft -f /etc/oxcrawl-runner-firewall.nft
ExecStop=/usr/sbin/nft delete table inet oxcrawl_runner

[Install]
WantedBy=multi-user.target
UNIT
systemctl enable --now oxcrawl-runner-firewall.service

for lane in core gateway edge web; do
    user="gha-$lane"
    id "$user" >/dev/null 2>&1 || useradd --create-home --user-group --shell /bin/bash "$user"
    if ! grep -q "^$user:" /etc/subuid; then
        start=$((100000 + 65536 * ($(id -u "$user") - 1000)))
        usermod --add-subuids "$start-$((start + 65535))" \
            --add-subgids "$start-$((start + 65535))" "$user"
    fi
    loginctl enable-linger "$user"
    install -d -m 0750 -o "$user" -g "$user" "/home/$user/actions-runner" "/home/$user/tool-cache"
done

install -d -m 0755 /var/lib/oxcrawl-build-runner
touch /var/lib/oxcrawl-build-runner/bootstrapped
