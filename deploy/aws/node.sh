#!/bin/bash
set -euo pipefail
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04
case "$(uname -r)" in
  7.0.*-*) ;;
  *) echo 'Ubuntu 26.04 hosts require Linux 7.0.' >&2; exit 1 ;;
esac
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends docker.io xfsprogs
systemctl enable --now docker
mkdir -p /data
if [ -b /dev/nvme1n1 ]; then
  blkid /dev/nvme1n1 || mkfs.xfs /dev/nvme1n1
  grep -q nvme1n1 /etc/fstab || echo "/dev/nvme1n1 /data xfs defaults,nofail 0 2" >> /etc/fstab
  mount /data || true
fi
if [ "${role}" = "pd" ]; then
  docker run -d --name pd --network host --restart always \
    -v /data:/data pingcap/pd:v8.5.0 \
    --name=pd${index} \
    --client-urls=http://0.0.0.0:2379 \
    --peer-urls=http://0.0.0.0:2380 \
    --advertise-client-urls=http://${advertise}:2379 \
    --advertise-peer-urls=http://${advertise}:2380 \
    --initial-cluster=${peers} \
    --data-dir=/data
else
  advertise="$(hostname -I | awk '{print $1}')"
  docker run -d --name tikv --network host --restart always \
    -v /data:/data pingcap/tikv:v8.5.0 \
    --addr=0.0.0.0:20160 \
    --advertise-addr="$${advertise}:20160" \
    --status-addr=0.0.0.0:20180 \
    --pd=${pd} \
    --data-dir=/data
fi
