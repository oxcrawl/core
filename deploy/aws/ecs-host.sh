#!/bin/bash
# ECS host bootstrap for crawl4rs. Official ECS AMIs still ship kernel 6.1;
# this upgrades in place to 6.18 and loads BBR/tls + busy-poll so fetch-uring
# NAPI / SQPOLL / KTLS stay available after instance replace.
#
# Terraform templatefile: $${var} stays bash; ${ecs_cluster} is injected.
set -euo pipefail

CLUSTER="${ecs_cluster}"
TARGET_KERNEL="6.18"

mkdir -p /etc/ecs
grep -q "^ECS_CLUSTER=" /etc/ecs/ecs.config 2>/dev/null \
  || echo "ECS_CLUSTER=$${CLUSTER}" >> /etc/ecs/ecs.config

# Images use immutable release tags/digests. Reuse images already pulled by
# this agent, while leaving automatic cleanup enabled for disk space control.
sed -i '/^ECS_IMAGE_PULL_BEHAVIOR=/d' /etc/ecs/ecs.config
echo 'ECS_IMAGE_PULL_BEHAVIOR=once' >> /etc/ecs/ecs.config

printf '%s\n' tcp_bbr tls > /etc/modules-load.d/crawl4rs.conf
modprobe tcp_bbr || true
modprobe tls || true

cat >/etc/sysctl.d/99-crawl4rs-net.conf <<'EOF'
net.core.default_qdisc = fq
net.ipv4.tcp_congestion_control = bbr
net.core.busy_poll = 50
net.core.busy_read = 50
net.core.netdev_max_backlog = 16384
net.core.somaxconn = 4096
net.ipv4.tcp_fastopen = 3
net.ipv4.tcp_tw_reuse = 1
EOF
sysctl -p /etc/sysctl.d/99-crawl4rs-net.conf >/dev/null 2>&1 || true

current="$$(uname -r)"
case "$${current}" in
  $${TARGET_KERNEL}.*)
    exit 0
    ;;
esac

pkg="kernel$${TARGET_KERNEL}"
dnf install -y "$${pkg}"
version="$$(rpm -q --qf '%%{version}-%%{release}.%%{arch}\n' "$${pkg}" | sort -V | tail -1)"
test -f "/boot/vmlinuz-$${version}"
grubby --set-default "/boot/vmlinuz-$${version}"
# First boot finishes ECS join on 6.1; reboot once onto 6.18.
if ! grep -q crawl4rs-kernel-rebooted /var/lib/crawl4rs-host-state 2>/dev/null; then
  mkdir -p /var/lib
  echo crawl4rs-kernel-rebooted >> /var/lib/crawl4rs-host-state
  systemctl reboot
fi
