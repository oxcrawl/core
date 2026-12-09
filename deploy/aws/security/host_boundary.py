#!/usr/bin/env python3
"""Block instance metadata for the dedicated non-root broker; retain ECS task credentials."""
from ops import load,ssm_start,ssm_wait

SCRIPT=r'''set -eu
umask 077
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y --no-install-recommends nftables >/dev/null
install -d -m 0700 /etc/oxcrawl-security
cat > /etc/oxcrawl-security/metadata.nft <<'NFT'
table inet oxcrawl_signer_metadata {
 chain output {
  type filter hook output priority -5; policy accept;
  meta skuid 65532 ip daddr 169.254.169.254 reject
  meta skuid 65532 ip6 daddr fd00:ec2::254 reject
 }
}
NFT
cat > /etc/systemd/system/oxcrawl-signer-metadata.service <<'UNIT'
[Unit]
Description=Protect signer from instance metadata while preserving task role endpoint
Before=ecs.service
After=network-pre.target
[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/usr/sbin/nft -f /etc/oxcrawl-security/metadata.nft
ExecStop=/usr/sbin/nft delete table inet oxcrawl_signer_metadata
[Install]
WantedBy=multi-user.target
UNIT
nft -c -f /etc/oxcrawl-security/metadata.nft
systemctl daemon-reload
systemctl enable --now oxcrawl-signer-metadata.service
nft list table inet oxcrawl_signer_metadata
python3 - <<'PYHOST'
import os,urllib.request
os.setgroups([]);os.setgid(65532);os.setuid(65532)
request=urllib.request.Request('http://169.254.169.254/latest/api/token',method='PUT',headers={'X-aws-ec2-metadata-token-ttl-seconds':'60'})
try:
 urllib.request.urlopen(request,timeout=2)
except OSError:print('broker UID instance metadata blocked')
else:raise RuntimeError('instance metadata unexpectedly reachable')
PYHOST
'''

if __name__=='__main__':
 i=load('signer-instance.json')['Instances'][0]['InstanceId']
 c=ssm_start(i,SCRIPT,'signer-metadata-boundary')
 r=ssm_wait(i,c,'signer-metadata-boundary',90)
 print(r['StandardOutputContent'].strip())
