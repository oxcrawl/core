#!/usr/bin/env python3
"""Operator primitives for the explicitly approved signing isolation rollout.

Importing this module performs no operation. AWS outputs stay in a private journal;
secret values use anonymous memory descriptors, never command arguments or SSM/user-data scripts.
"""
import base64
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from production import config

REGION = config.region
ACCOUNT = config.account
SOURCE_INSTANCE = config.source_instance
KEY_ARN = config.kms_key_arn
AUDIT_BUCKET = config.audit_bucket
ROOT = Path(os.environ.get("CORE_SECURITY_DEPLOY", str(Path.home()/".local/state/core-security/approved-20261114")))


def save(name, value):
    ROOT.mkdir(parents=True,mode=0o700,exist_ok=True)
    os.chmod(ROOT,0o700)
    path=ROOT/name
    descriptor=os.open(path,os.O_CREAT|os.O_TRUNC|os.O_WRONLY,0o600)
    with os.fdopen(descriptor,"w") as output:json.dump(value,output,indent=2);output.write("\n")
    return value


def load(name): return json.loads((ROOT/name).read_text())


def aws(*args, payload=None, region=REGION):
    command=["aws",*args,"--region",region,"--output","json","--no-cli-pager"]
    descriptor=None
    if payload is not None:
        descriptor=os.memfd_create("core-security-request",os.MFD_CLOEXEC)
        os.write(descriptor,json.dumps(payload).encode());os.lseek(descriptor,0,os.SEEK_SET)
        command += ["--cli-input-json",f"file:///proc/self/fd/{descriptor}"]
    try:
        result=subprocess.run(command,pass_fds=(descriptor,) if descriptor is not None else (),capture_output=True,text=True,timeout=120)
    finally:
        if descriptor is not None:os.close(descriptor)
    if result.returncode:
        # Do not include payload/command bodies in exceptions or console logs.
        detail="secret operation rejected; values redacted" if args[0]=="secretsmanager" else result.stderr.strip()[-700:]
        raise RuntimeError(f"AWS {args[0]} {args[1]} failed: {detail}")
    return json.loads(result.stdout) if result.stdout.strip() else {}


def ssm_start(instance, script, name):
    encoded=base64.b64encode(script.encode()).decode()
    request=aws("ssm","send-command",payload={"InstanceIds":[instance],"DocumentName":"AWS-RunShellScript",
        "Comment":"approved core signing isolation: "+name,"Parameters":{"commands":["set -eu", "printf '%s' '"+encoded+"' | base64 -d | /bin/bash"]},"TimeoutSeconds":600})
    save(name+"-command.json",request)
    return request["Command"]["CommandId"]


def ssm_result(instance, command, name):
    result=aws("ssm","get-command-invocation","--instance-id",instance,"--command-id",command)
    save(name+"-result.json",result)
    return result


def ssm_wait(instance, command, name, seconds=600):
    until=time.monotonic()+seconds
    while time.monotonic()<until:
        try:result=ssm_result(instance,command,name)
        except RuntimeError as error:
            if "InvocationDoesNotExist" not in str(error):raise
            time.sleep(2);continue
        if result["Status"]=="Success":return result
        if result["Status"] in {"Failed","Cancelled","TimedOut"}:raise RuntimeError(name+" failed; inspect private result")
        time.sleep(3)
    raise TimeoutError(name)


def role(name, trust, policy):
    try:
        aws("iam","get-role","--role-name",name)
    except RuntimeError as error:
        if "NoSuchEntity" not in str(error):raise
        aws("iam","create-role","--role-name",name,"--assume-role-policy-document",json.dumps(trust),"--max-session-duration","3600")
    else:
        raise RuntimeError("planned new role already exists; inspect rather than overwrite: "+name)
    aws("iam","put-role-policy","--role-name",name,"--policy-name","SigningIsolationV1","--policy-document",json.dumps(policy))


def secret(name, value):
    result=aws("secretsmanager","create-secret",payload={"Name":name,"SecretString":value,
        "Tags":[{"Key":"service","Value":"oxcrawl-signing"}]})
    return {k:result[k] for k in ["ARN","Name","VersionId"]}


def wait_snapshots():
    ids=[s["SnapshotId"] for s in load("snapshots.json")["Snapshots"]]
    result=aws("ec2","describe-snapshots","--snapshot-ids",*ids)
    save("snapshot-status.json",result)
    return all(s["State"]=="completed" for s in result["Snapshots"])


def renew_lock():
    lock=load('deploy-lock.json')
    for key in lock['keys']:
        aws('dynamodb','update-item',payload={'TableName':'oxcrawl-deploy-lock','Key':{'pk':{'S':key}},
            'UpdateExpression':'SET expires = :expires','ConditionExpression':'#owner = :owner',
            'ExpressionAttributeNames':{'#owner':'owner'},'ExpressionAttributeValues':{':owner':{'S':lock['owner']},':expires':{'N':str(int(time.time())+7200)}}})


def initialize():
    if (ROOT/"deploy-lock.json").exists():raise RuntimeError("deployment journal already owns a lock")
    caller=aws("sts","get-caller-identity")
    if caller["Account"]!=ACCOUNT:raise RuntimeError("wrong AWS account")
    services=aws("ecs","describe-services","--cluster","oxcrawl","--services",*["oxcrawl-"+n for n in ["worker","browser","web","gateway","data"]])
    expected={"worker":9,"browser":8,"web":8,"gateway":6,"data":1}
    for service in services["services"]:
        name=service["serviceName"].removeprefix("oxcrawl-")
        if not service["taskDefinition"].endswith(":"+str(expected[name])) or service["runningCount"]!=1 or service["pendingCount"]!=0:
            raise RuntimeError("service baseline drift")
        save(name+"-service-before.json",service)
        save(name+"-task-before.json",aws("ecs","describe-task-definition","--task-definition",service["taskDefinition"]))
    save("plan.json",{"approval":"User: Deploy and push directly", "account":ACCOUNT,"region":REGION,
        "mode":"migration with existing 60 owned findings; mandatory capabilities still required",
        "source_instance":SOURCE_INSTANCE,"signer_compute":"one dedicated c7i-flex.large, encrypted 32GiB gp3, IMDSv2 hop 1, no inbound SSH",
        "transport":"dedicated host TLS on 443 with pinned private CA; loopback broker; source PD/TiKV only through mutual TLS on 9444/9445 restricted to signer private IP",
        "unchanged":["KMS Ed25519 key/public identity","region/256 partitions/protocol","gateway/web/data tasks","existing host kernel/EIP/public DNS"],
        "backup":"multi-volume crash-consistent EBS snapshot; private task/policy/config journal; no database migration",
        "rollback":"pause admission, stop changed workers, restore captured key/worker/bucket policies, restore worker:9 and browser:8 counts; stop new signer; retain evidence/logging/key",
        "stop_conditions":["mandatory container probe failure","private TLS/identity failure","lease/audit/signature failure","production health regression"]})
    owner="security-"+str(int(time.time()))
    keys=["ecs"]+["ecs:oxcrawl-"+n for n in ["worker","browser","gateway","web"]]
    now=int(time.time())
    acquired=[]
    try:
        for key in keys:
            aws("dynamodb","put-item",payload={"TableName":"oxcrawl-deploy-lock","Item":{"pk":{"S":key},"owner":{"S":owner},"expires":{"N":str(now+7200)}},
                "ConditionExpression":"attribute_not_exists(pk) OR expires < :now","ExpressionAttributeValues":{":now":{"N":str(now)}}})
            acquired.append(key)
    except Exception:
        for key in acquired:
            aws("dynamodb","delete-item",payload={"TableName":"oxcrawl-deploy-lock","Key":{"pk":{"S":key}},"ConditionExpression":"#owner = :owner","ExpressionAttributeNames":{"#owner":"owner"},"ExpressionAttributeValues":{":owner":{"S":owner}}})
        raise
    save("deploy-lock.json",{"owner":owner,"keys":keys})
    save("snapshots.json",aws("ec2","create-snapshots",payload={"InstanceSpecification":{"InstanceId":SOURCE_INSTANCE,"ExcludeBootVolume":False},"Description":"Approved signing isolation rollback backup 2026-11-14"}))
    for name,args in {
        "key-policy-before":["kms","get-key-policy","--key-id",KEY_ARN,"--policy-name","default"],
        "worker-sign-policy-before":["iam","get-role-policy","--role-name","oxcrawl-worker-regional-s3","--policy-name","SignedRequestEvidenceV1"],
        "bucket-policy-before":["s3api","get-bucket-policy","--bucket",AUDIT_BUCKET],
        "source-profile-before":["iam","get-instance-profile","--instance-profile-name","oxcrawl-ecs-instance"],
    }.items():save(name+".json",aws(*args))
    command=ssm_start(SOURCE_INSTANCE,"""set -eu
umask 077
backup=/var/lib/oxcrawl-security-backup/20261114
test ! -e "$backup"
mkdir -p "$backup"
cp -a /etc/ecs/ecs.config "$backup/ecs.config"
if [ -e /etc/docker/daemon.json ]; then cp -a /etc/docker/daemon.json "$backup/docker-daemon.json"; fi
nft list ruleset > "$backup/nft-before.txt"
ss -lnt > "$backup/listeners-before.txt"
sha256sum "$backup"/* > "$backup/SHA256SUMS"
uname -r
command -v stunnel || true
printf 'host_config_backup_verified\\n'
sha256sum -c "$backup/SHA256SUMS" >/dev/null
""","source-backup")
    save("source-backup-pending.json",{"command":command})
    print(json.dumps({"journal":str(ROOT),"snapshots_started":len(load("snapshots.json")["Snapshots"]),"source_backup_command":command}))


if __name__=="__main__":initialize()
