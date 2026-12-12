#!/usr/bin/env python3
"""Render reviewed ECS task revisions and public identity documents; no AWS mutations."""
import argparse
import base64
import copy
import datetime
import hashlib
import json
import os
from pathlib import Path
import re
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from production import config

ACCOUNT = config.account
REGION = config.region
ROLE=f"arn:aws:iam::{ACCOUNT}:role/oxcrawl-worker-regional-s3"
BUCKET=f"oxcrawl-request-audit-{REGION}-{ACCOUNT}"
READ_ONLY={"taskDefinitionArn","revision","status","requiresAttributes","compatibilities","registeredAt","registeredBy","deregisteredAt"}


def task_for(task, image, key_arn, raw_key, anchor=False):
    result={key:copy.deepcopy(value) for key,value in task.items() if key not in READ_ONLY}
    if result["family"] not in {"oxcrawl-worker","oxcrawl-browser"} or result["networkMode"]!="host" or result["taskRoleArn"]!=ROLE:
        raise ValueError("unexpected task boundary/role/network; re-review before rollout")
    expected={"admit","fetch-0","fetch-1"} if result["family"]=="oxcrawl-worker" else {"browser"}
    if {c["name"] for c in result["containerDefinitions"]}!=expected:
        raise ValueError("unexpected container membership")
    if not re.fullmatch(rf"{ACCOUNT}\.dkr\.ecr\.{REGION}\.amazonaws\.com/oxcrawl(?:-browser)?@sha256:[0-9a-f]{{64}}",image):
        raise ValueError("image must be pinned to the reviewed regional repository digest")
    for container in result["containerDefinitions"]:
        container["image"]=image
        settings={"OXCRAWL_REQUEST_AUDIT_BUCKET":BUCKET,"OXCRAWL_IO_POLICY":"migration","AWS_CHECKSUM_ALGORITHM":"sha256"}
        if container["name"]!="admit":
            settings.update({"OXCRAWL_REQUEST_SIGNING_REQUIRED":"1","OXCRAWL_KMS_KEY_ARN":key_arn,"OXCRAWL_KMS_PUBLIC_KEY":base64.b64encode(raw_key).decode(),"OXCRAWL_KMS_SIGNER_IDENTITY":"https://oxcrawl.com/","OXCRAWL_KMS_EXPECTED_ROLE_ARN":ROLE,"OXCRAWL_AUDIT_ANCHOR":"1" if container["name"]=="fetch-0" else "0"})
        if any(s["name"] in settings for s in container.get("secrets",[])):
            raise ValueError("refusing to override a secret-backed setting")
        existing={entry["name"]:entry["value"] for entry in container.get("environment",[])}
        if any(name.startswith("OXCRAWL_SIGNER_") for name in existing):
            raise ValueError("legacy signer backend must be reviewed before switching to KMS")
        existing.update(settings)
        container["environment"]=[{"name":name,"value":value} for name,value in sorted(existing.items())]
    return result


def runtime_policy(key_arn):
    if not re.fullmatch(rf"arn:aws:kms:{REGION}:{ACCOUNT}:key/[0-9a-f-]{{36}}",key_arn):
        raise ValueError("KMS key must be an immutable regional key ARN")
    return {"Version":"2012-10-17","Statement":[
        {"Sid":"SignCrawlerRequestsOnly","Effect":"Allow","Action":"kms:Sign","Resource":key_arn,"Condition":{"StringEquals":{"kms:SigningAlgorithm":"ED25519_SHA_512","kms:MessageType":"RAW"}}},
        {"Sid":"AppendAndReadRegionalEvidence","Effect":"Allow","Action":["s3:PutObject","s3:GetObject"],"Resource":f"arn:aws:s3:::{BUCKET}/request-audit-v1/*"},
        {"Sid":"InventoryRegionalEvidence","Effect":"Allow","Action":"s3:ListBucket","Resource":f"arn:aws:s3:::{BUCKET}","Condition":{"StringLike":{"s3:prefix":["request-audit-v1/*"]}}}
    ]}


def bucket_policy():
    resource=f"arn:aws:s3:::{BUCKET}/request-audit-v1/*"
    return {"Version":"2012-10-17","Statement":[
        {"Sid":"RequireTLS","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":[f"arn:aws:s3:::{BUCKET}",f"arn:aws:s3:::{BUCKET}/*"],"Condition":{"Bool":{"aws:SecureTransport":"false"}}},
        {"Sid":"RequireCreateOnlyEvidenceWrites","Effect":"Deny","Principal":"*","Action":"s3:PutObject","Resource":resource,"Condition":{"Null":{"s3:if-none-match":"true"}}},
        {"Sid":"NoWorkerEvidenceDestruction","Effect":"Deny","Principal":{"AWS":ROLE},"Action":["s3:DeleteObject","s3:DeleteObjectVersion","s3:BypassGovernanceRetention","s3:PutObjectRetention","s3:PutObjectLegalHold"],"Resource":resource}
    ]}


def write(directory,name,value):
    path=directory/name
    raw=(json.dumps(value,indent=2,sort_keys=True)+"\n").encode() if not isinstance(value,bytes) else value
    descriptor=os.open(path,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600)
    with os.fdopen(descriptor,"wb") as output:output.write(raw)
    return hashlib.sha256(raw).hexdigest()


def render(args):
    capture=Path(args.capture)
    manifest=json.loads((capture/"manifest.json").read_text())
    if manifest["account"]!=ACCOUNT or manifest["region"]!=REGION:raise ValueError("wrong captured account/region")
    for filename,digest in manifest["resources"].items():
        if hashlib.sha256((capture/filename).read_bytes()).hexdigest()!=digest:raise ValueError("captured rollback baseline was modified")
    public=json.loads(Path(args.public_key).read_text())
    if public["KeySpec"]!="ECC_NIST_EDWARDS25519" or public["KeyUsage"]!="SIGN_VERIFY" or "ED25519_SHA_512" not in public["SigningAlgorithms"]:raise ValueError("incompatible signing key")
    key_arn=public["KeyId"];policy=runtime_policy(key_arn)
    spki=base64.b64decode(public["PublicKey"],validate=True)
    # RFC 8410 Ed25519 SubjectPublicKeyInfo has this exact prefix and 32 raw key bytes.
    if len(spki)!=44 or spki[:12]!=bytes.fromhex("302a300506032b6570032100"):raise ValueError("unexpected Ed25519 SPKI encoding")
    raw=spki[12:]
    output=Path(args.output);output.mkdir(mode=0o700,parents=True,exist_ok=False);os.chmod(output,0o700)
    digests={}
    for service,image in [("oxcrawl-worker",args.worker_image),("oxcrawl-browser",args.browser_image)]:
        original=json.loads((capture/f"{service}-task-before.json").read_text())["taskDefinition"]
        desired=task_for(original,image,key_arn,raw)
        digests[f"{service}-task.json"]=write(output,f"{service}-task.json",desired)
    web=json.loads((capture/"oxcrawl-web-task-before.json").read_text())["taskDefinition"]
    web={key:copy.deepcopy(value) for key,value in web.items() if key not in READ_ONLY}
    if web["family"]!="oxcrawl-web" or len(web["containerDefinitions"])!=1:raise ValueError("unexpected web task")
    if any(v["name"]=="signing-public" for v in web.get("volumes",[])):raise ValueError("signing volume already exists; re-review rotation separately")
    web.setdefault("volumes",[]).append({"name":"signing-public","host":{"sourcePath":"/var/lib/oxcrawl-signing-public"}})
    web["containerDefinitions"][0].setdefault("mountPoints",[]).append({"sourceVolume":"signing-public","containerPath":"/usr/share/nginx/signing","readOnly":True})
    digests["oxcrawl-web-task.json"]=write(output,"oxcrawl-web-task.json",web)
    write(output,"worker-evidence-policy.json",policy)
    write(output,"audit-bucket-policy.json",bucket_policy())
    write(output,"audit-bucket-retention.json",{"ObjectLockEnabled":"Enabled","Rule":{"DefaultRetention":{"Mode":"GOVERNANCE","Days":90}}})
    write(output,"audit-bucket-lifecycle.json",{"Rules":[{"ID":"ExpireRequestEvidenceAfterRetention","Status":"Enabled","Filter":{"Prefix":"request-audit-v1/"},"Expiration":{"Days":91},"NoncurrentVersionExpiration":{"NoncurrentDays":91},"AbortIncompleteMultipartUpload":{"DaysAfterInitiation":1}}]})
    now=int(datetime.datetime.now(datetime.timezone.utc).timestamp())
    keys={"profile":"oxcrawl-request-v1","identity":"https://oxcrawl.com/","state":"preparing","http_signature_algorithm":"ed25519","keys":[{"kid":key_arn,"kty":"OKP","crv":"Ed25519","use":"sig","x":base64.urlsafe_b64encode(raw).decode().rstrip("="),"status":"active","valid_from":now}]}
    write(output,"keys.json",keys)
    write(output,"egress.json",{"profile":"oxcrawl-egress-v1","region":REGION,"addresses":[f"{config.crawl_egress}/32"],"verified_at":now})
    write(output,"review.json",{"account":ACCOUNT,"region":REGION,"cluster":"oxcrawl","migration_mode_approval_required":True,"task_digests":digests,"baseline":str(capture.resolve()),"data_service_unchanged":"oxcrawl-data:1","gateway_unchanged":"oxcrawl-gateway:6","key_arn":key_arn,"audit_bucket":BUCKET,"public_state":"preparing"})
    print(json.dumps({"directory":str(output.resolve()),"tasks":list(digests),"key_id":key_arn,"production_mutations":False}))


if __name__=="__main__":
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ["capture","public-key","worker-image","browser-image","output"]:parser.add_argument("--"+name,required=True)
    render(parser.parse_args())
