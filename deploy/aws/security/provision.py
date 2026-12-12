#!/usr/bin/env python3
"""Approved additive signer infrastructure; existing services and key policy stay unchanged."""
import base64
import json
import os
import re
import time
import zlib
from ops import ROOT, aws, load, role, save
import render


def main():
    if not (ROOT/"deploy-lock.json").exists():raise RuntimeError("acquire the approved deployment lock first")
    if (ROOT/"signer-instance.json").exists():raise RuntimeError("instance already provisioned; use the journal")
    ami = os.environ.get("OXCRAWL_SIGNER_UBUNTU_AMI", "")
    if not re.fullmatch(r"ami-[0-9a-f]{17}", ami):
        raise RuntimeError("Set OXCRAWL_SIGNER_UBUNTU_AMI to the verified Ubuntu 26.04 Linux 7.0 ECS AMI")
    task_trust=render.trust()
    role("oxcrawl-request-signer",task_trust,render.signer_policy())
    admin_trust=render.document([{"Effect":"Allow","Principal":{"AWS":render.ROOT},"Action":"sts:AssumeRole","Condition":{"Bool":{"aws:MultiFactorAuthPresent":"true"}}}])
    role("oxcrawl-signing-key-admin",admin_trust,render.document([
        {"Effect":"Allow","Action":render.ADMIN_ACTIONS,"Resource":render.KEY},
        {"Effect":"Deny","Action":["kms:Sign","kms:CreateGrant","kms:ScheduleKeyDeletion"],"Resource":render.KEY}]))
    from ops import secret
    import secrets
    token=secret("oxcrawl/security/signer-token",secrets.token_urlsafe(32))
    save("token-secret.json",token)
    execution_policy=render.document([
        {"Effect":"Allow","Action":"ecr:GetAuthorizationToken","Resource":"*"},
        {"Effect":"Allow","Action":["ecr:BatchGetImage","ecr:GetDownloadUrlForLayer"],"Resource":f"arn:aws:ecr:{render.REGION}:{render.ACCOUNT}:repository/oxcrawl"},
        {"Effect":"Allow","Action":["logs:CreateLogStream","logs:PutLogEvents"],"Resource":f"arn:aws:logs:{render.REGION}:{render.ACCOUNT}:log-group:/oxcrawl/request-signer:*"},
        {"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":token["ARN"]},
    ])
    role("oxcrawl-request-signer-execution",task_trust,execution_policy)
    instance_trust=render.document([{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}])
    role("oxcrawl-signing-instance",instance_trust,render.document([{"Effect":"Deny","Action":"kms:Sign","Resource":render.KEY}]))
    for policy in ["AmazonEC2ContainerServiceforEC2Role","AmazonSSMManagedInstanceCore"]:
        arn="arn:aws:iam::aws:policy/"+("service-role/" if policy.startswith("AmazonEC2Container") else "")+policy
        aws("iam","attach-role-policy","--role-name","oxcrawl-signing-instance","--policy-arn",arn)
    aws("iam","create-instance-profile","--instance-profile-name","oxcrawl-signing-instance")
    aws("iam","add-role-to-instance-profile","--instance-profile-name","oxcrawl-signing-instance","--role-name","oxcrawl-signing-instance")
    for group in ["/oxcrawl/request-signer","/oxcrawl/security-trail"]:
        aws("logs","create-log-group","--log-group-name",group)
        aws("logs","put-retention-policy","--log-group-name",group,"--retention-in-days","90")
    save("signing-cluster.json",aws("ecs","create-cluster","--cluster-name","oxcrawl-signing"))
    sg=aws("ec2","create-security-group",payload={"GroupName":"oxcrawl-signing-isolated","Description":"Dedicated signing host: private TLS only","VpcId":render.config.vpc_id})["GroupId"]
    save("signer-sg.json",{"GroupId":sg})
    aws("ec2","authorize-security-group-ingress",payload={"GroupId":sg,"IpPermissions":[{"IpProtocol":"tcp","FromPort":443,"ToPort":443,"UserIdGroupPairs":[{"GroupId":render.config.capacity_security_group,"Description":"Existing crawl capacity only"}]}]})
    # Replace broad default egress with HTTPS plus the two mTLS data endpoints.
    aws("ec2","revoke-security-group-egress",payload={"GroupId":sg,"IpPermissions":[{"IpProtocol":"-1","IpRanges":[{"CidrIp":"0.0.0.0/0"}]}]})
    aws("ec2","authorize-security-group-egress",payload={"GroupId":sg,"IpPermissions":[
        {"IpProtocol":"tcp","FromPort":443,"ToPort":443,"IpRanges":[{"CidrIp":"0.0.0.0/0","Description":"AWS TLS endpoints and package bootstrap"}]},
        {"IpProtocol":"tcp","FromPort":80,"ToPort":80,"IpRanges":[{"CidrIp":"0.0.0.0/0","Description":"Initial signed Ubuntu repository bootstrap; remove after setup"}]},
        {"IpProtocol":"tcp","FromPort":9444,"ToPort":9445,"IpRanges":[{"CidrIp":render.config.data_tunnel_cidr,"Description":"Mutually authenticated PD and TiKV tunnels"}]},
    ]})
    profile=json.loads((ROOT.parent/"20261114T053919Z/local-ring-seccomp.json").read_text())
    compressed=base64.b64encode(zlib.compress(json.dumps(profile).encode())).decode()
    bootstrap="""#!/bin/bash
set -euo pipefail
. /etc/os-release
test "$ID:$VERSION_ID" = ubuntu:26.04
case "$(uname -r)" in
  7.0.*-*) ;;
  *) echo 'Ubuntu 26.04 hosts require Linux 7.0.' >&2; exit 1 ;;
esac
test "$(cat /proc/sys/kernel/io_uring_disabled)" = 0
systemctl cat ecs.service >/dev/null
umask 077
mkdir -p /etc/ecs /etc/oxcrawl-security
cat > /etc/ecs/ecs.config <<'EOF'
ECS_CLUSTER=oxcrawl-signing
ECS_RESERVED_MEMORY=512
ECS_ENABLE_TASK_IAM_ROLE=true
ECS_ENABLE_TASK_IAM_ROLE_NETWORK_HOST=true
ECS_AWSVPC_BLOCK_IMDS=true
ECS_IMAGE_PULL_BEHAVIOR=once
EOF
python3 - <<'PYCODE'
import base64,zlib,json,pathlib
path=pathlib.Path('/etc/oxcrawl-security/seccomp.json')
path.write_bytes(zlib.decompress(base64.b64decode('PROFILE')))
path.chmod(0o600)
p=pathlib.Path('/etc/docker/daemon.json')
d=json.loads(p.read_text()) if p.exists() else {}
d['seccomp-profile']=str(path)
p.write_text(json.dumps(d))
PYCODE
export DEBIAN_FRONTEND=noninteractive
apt-get update
apt-get install -y --no-install-recommends stunnel4 nftables
systemctl restart docker
systemctl enable ecs
systemctl start --no-block ecs
""".replace("PROFILE",compressed)
    save("signer-bootstrap-public.json",{"ami":ami,"script":bootstrap,"seccomp_source":"local tested deny-default OCI profile; only ring syscalls added"})
    time.sleep(12) # IAM instance profile propagation, no request payload work.
    instance=launch(ami,bootstrap,sg)
    save("signer-instance.json",instance)
    print(json.dumps({"instance":instance["Instances"][0]["InstanceId"],"security_group":sg,"status":"bootstrapping; production services unchanged"}))


def launch(ami,bootstrap,sg):
    # Free-plan accounts reject t3.medium. Use the same eligible x86 class as the
    # existing host, without changing the account plan or enabling credit charges.
    return aws("ec2","run-instances",payload={"ImageId":ami,"InstanceType":"c7i-flex.large","MinCount":1,"MaxCount":1,
        "ClientToken":"core-signing-isolation-20261114-c7i", "IamInstanceProfile":{"Name":"oxcrawl-signing-instance"},
        "NetworkInterfaces":[{"DeviceIndex":0,"SubnetId":"subnet-0121f2ae71fcdf45f","Groups":[sg],"AssociatePublicIpAddress":True,"DeleteOnTermination":True}],
        "BlockDeviceMappings":[{"DeviceName":"/dev/xvda","Ebs":{"VolumeSize":32,"VolumeType":"gp3","Encrypted":True,"DeleteOnTermination":True}}],
        "MetadataOptions":{"HttpTokens":"required","HttpPutResponseHopLimit":1,"HttpEndpoint":"enabled","InstanceMetadataTags":"disabled"},
        "UserData":base64.b64encode(bootstrap.encode()).decode(),
        "TagSpecifications":[{"ResourceType":"instance","Tags":[{"Key":"Name","Value":"oxcrawl-isolated-signer"},{"Key":"service","Value":"oxcrawl-signing"}]}]})


if __name__=="__main__":main()
