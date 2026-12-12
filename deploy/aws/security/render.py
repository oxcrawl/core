#!/usr/bin/env python3
"""Render review-only security changes from a private capture. Never calls AWS or applies changes."""
import argparse
import base64
import copy
import hashlib
import json
import os
from pathlib import Path
import re
import sys
from urllib.parse import urlsplit

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from production import config

ACCOUNT = config.account
REGION = config.region
KEY = config.kms_key_arn
SOURCE_INSTANCE = config.source_instance
WORKER = f"arn:aws:iam::{ACCOUNT}:role/oxcrawl-worker-regional-s3"
SIGNER = f"arn:aws:iam::{ACCOUNT}:role/oxcrawl-request-signer"
EXECUTION = f"arn:aws:iam::{ACCOUNT}:role/oxcrawl-request-signer-execution"
ADMIN = f"arn:aws:iam::{ACCOUNT}:role/oxcrawl-signing-key-admin"
ROOT = f"arn:aws:iam::{ACCOUNT}:root"
BUCKET = f"oxcrawl-request-audit-{REGION}-{ACCOUNT}"
SECURITY_BUCKET = f"oxcrawl-security-audit-{REGION}-{ACCOUNT}"
TRAIL = f"arn:aws:cloudtrail:{REGION}:{ACCOUNT}:trail/oxcrawl-security"
TRAIL_ROLE = f"arn:aws:iam::{ACCOUNT}:role/oxcrawl-security-trail-logs"
READ_ONLY = {"taskDefinitionArn", "revision", "status", "requiresAttributes", "compatibilities", "registeredAt", "registeredBy", "deregisteredAt"}
ADMIN_ACTIONS = ["kms:DescribeKey", "kms:GetKeyPolicy", "kms:PutKeyPolicy", "kms:ListGrants", "kms:RevokeGrant", "kms:GetPublicKey", "kms:EnableKey", "kms:DisableKey", "kms:CancelKeyDeletion", "kms:TagResource", "kms:UntagResource"]


def document(statements):
    return {"Version": "2012-10-17", "Statement": statements}


def key_policy(source_ip=None):
    policy = document([
        {"Sid": "AccountRecoveryAndAdministration", "Effect": "Allow", "Principal": {"AWS": ROOT}, "Action": ADMIN_ACTIONS, "Resource": "*"},
        {"Sid": "ReviewedKeyAdministrators", "Effect": "Allow", "Principal": {"AWS": ADMIN}, "Action": ADMIN_ACTIONS, "Resource": "*"},
        {"Sid": "BrokerSignOnly", "Effect": "Allow", "Principal": {"AWS": SIGNER}, "Action": "kms:Sign", "Resource": "*", "Condition": {"StringEquals": {"kms:SigningAlgorithm": "ED25519_SHA_512", "kms:MessageType": "RAW"}}},
        {"Sid": "DenyOtherSignersEvenWithIAMOrGrants", "Effect": "Deny", "Principal": "*", "Action": "kms:Sign", "Resource": "*", "Condition": {"ArnNotEquals": {"aws:PrincipalArn": SIGNER}}},
        {"Sid": "DenyUnreviewedKeyAdministration", "Effect": "Deny", "Principal": "*", "Action": ADMIN_ACTIONS, "Resource": "*", "Condition": {"ArnNotEquals": {"aws:PrincipalArn": [ROOT, ADMIN]}}},
        {"Sid": "RequirePolicyReviewBeforeGrantOrDeletion", "Effect": "Deny", "Principal": "*", "Action": ["kms:CreateGrant", "kms:ScheduleKeyDeletion"], "Resource": "*"},
    ])
    if source_ip is not None:
        import ipaddress
        address=ipaddress.IPv4Address(source_ip)
        if address.is_private or address.is_unspecified or address.is_loopback:
            raise ValueError("use the dedicated signer's reserved public egress address")
        policy["Statement"].append({"Sid":"DenySigningOutsideDedicatedEgress","Effect":"Deny","Principal":"*","Action":"kms:Sign","Resource":"*",
            "Condition":{"NotIpAddress":{"aws:SourceIp":str(address)+"/32"}}})
    return policy


def trust():
    return document([{"Effect": "Allow", "Principal": {"Service": "ecs-tasks.amazonaws.com"}, "Action": "sts:AssumeRole", "Condition": {
        "StringEquals": {"aws:SourceAccount": ACCOUNT}, "ArnLike": {"aws:SourceArn": f"arn:aws:ecs:{REGION}:{ACCOUNT}:*"}}}])


def signer_policy():
    return document([
        {"Sid": "OnlyPinnedSigningKey", "Effect": "Allow", "Action": "kms:Sign", "Resource": KEY, "Condition": {"StringEquals": {"kms:SigningAlgorithm": "ED25519_SHA_512", "kms:MessageType": "RAW"}}},
        {"Sid": "CreateAuthorizationEvidence", "Effect": "Allow", "Action": "s3:PutObject", "Resource": f"arn:aws:s3:::{BUCKET}/request-audit-v1/records/*"},
    ])


def audit_artifacts():
    log_group = f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:/oxcrawl/security-trail:*"
    return {
        "security-bucket-create.json": {"Bucket":SECURITY_BUCKET,"CreateBucketConfiguration":{"LocationConstraint":REGION}},
        "security-bucket-access.json": {"Bucket":SECURITY_BUCKET,"PublicAccessBlockConfiguration":{k:True for k in ["BlockPublicAcls","IgnorePublicAcls","BlockPublicPolicy","RestrictPublicBuckets"]}},
        "security-bucket-versioning.json": {"Bucket":SECURITY_BUCKET,"VersioningConfiguration":{"Status":"Enabled"}},
        "security-bucket-encryption.json": {"Bucket":SECURITY_BUCKET,"ServerSideEncryptionConfiguration":{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}},
        "security-bucket-policy.json": document([
            {"Sid":"TrailACLCheck","Effect":"Allow","Principal":{"Service":"cloudtrail.amazonaws.com"},"Action":"s3:GetBucketAcl","Resource":f"arn:aws:s3:::{SECURITY_BUCKET}","Condition":{"StringEquals":{"aws:SourceArn":TRAIL}}},
            {"Sid":"TrailWrite","Effect":"Allow","Principal":{"Service":"cloudtrail.amazonaws.com"},"Action":"s3:PutObject","Resource":f"arn:aws:s3:::{SECURITY_BUCKET}/AWSLogs/{ACCOUNT}/*","Condition":{"StringEquals":{"aws:SourceArn":TRAIL,"s3:x-amz-acl":"bucket-owner-full-control"}}},
            {"Sid":"RequireTLS","Effect":"Deny","Principal":"*","Action":"s3:*","Resource":[f"arn:aws:s3:::{SECURITY_BUCKET}",f"arn:aws:s3:::{SECURITY_BUCKET}/*"],"Condition":{"Bool":{"aws:SecureTransport":"false"}}},
            {"Sid":"NoApplicationDeletion","Effect":"Deny","Principal":{"AWS":[WORKER,SIGNER]},"Action":["s3:DeleteObject","s3:DeleteObjectVersion"],"Resource":f"arn:aws:s3:::{SECURITY_BUCKET}/*"},
        ]),
        "trail-log-role-trust.json": document([{"Effect":"Allow","Principal":{"Service":"cloudtrail.amazonaws.com"},"Action":"sts:AssumeRole","Condition":{"StringEquals":{"aws:SourceAccount":ACCOUNT,"aws:SourceArn":TRAIL}}}]),
        "trail-log-role-policy.json": document([{"Effect":"Allow","Action":["logs:CreateLogStream","logs:PutLogEvents"],"Resource":log_group}]),
        "trail-create.json": {"Name":"oxcrawl-security","S3BucketName":SECURITY_BUCKET,"IncludeGlobalServiceEvents":True,"IsMultiRegionTrail":True,
            "EnableLogFileValidation":True,"CloudWatchLogsLogGroupArn":log_group,"CloudWatchLogsRoleArn":TRAIL_ROLE},
        "trail-selectors.json": {"TrailName":TRAIL,"EventSelectors":[{"ReadWriteType":"All","IncludeManagementEvents":True,"ExcludeManagementEventSources":[]}]},
        "trail-sign-failure-filter.json": {"logGroupName":"/oxcrawl/security-trail","filterName":"kms-sign-failures",
            "filterPattern":'{ ($.eventSource = "kms.amazonaws.com") && ($.eventName = "Sign") && ($.errorCode = *) }',
            "metricTransformations":[{"metricName":"KmsSignFailures","metricNamespace":"Oxcrawl/Security","metricValue":"1","defaultValue":0}]},
        "trail-key-change-filter.json": {"logGroupName":"/oxcrawl/security-trail","filterName":"kms-key-control-changes",
            "filterPattern":'{ ($.eventSource = "kms.amazonaws.com") && (($.eventName = "PutKeyPolicy") || ($.eventName = "CreateGrant") || ($.eventName = "DisableKey") || ($.eventName = "ScheduleKeyDeletion")) }',
            "metricTransformations":[{"metricName":"KmsKeyControlChanges","metricNamespace":"Oxcrawl/Security","metricValue":"1","defaultValue":0}]},
        "security-alarm-definitions.json": [
            {"AlarmName":"oxcrawl-"+metric,"Namespace":"Oxcrawl/Security","MetricName":metric,"Statistic":"Sum","Period":60,
             "EvaluationPeriods":1,"Threshold":1,"ComparisonOperator":"GreaterThanOrEqualToThreshold","TreatMissingData":"notBreaching",
             "AlarmActions":[f"arn:aws:sns:{REGION}:{ACCOUNT}:oxcrawl-security-alerts"]} for metric in ["KmsSignFailures","KmsKeyControlChanges"]],
    }


def worker_policy(baseline):
    policy = copy.deepcopy(baseline)
    statements = policy["Statement"]
    signing = [s for s in statements if s.get("Sid") == "SignCrawlerRequestsOnly"]
    if len(signing) != 1 or signing[0].get("Action") != "kms:Sign" or signing[0].get("Resource") != KEY:
        raise ValueError("unexpected existing signing permission; re-review baseline")
    policy["Statement"] = [s for s in statements if s.get("Sid") != "SignCrawlerRequestsOnly"]
    return policy


def bucket_policy(baseline):
    policy = copy.deepcopy(baseline)
    if any(s.get("Sid") == "BrokerOwnsAuthorizationRecords" for s in policy["Statement"]):
        raise ValueError("capture already contains the new policy")
    policy["Statement"].extend([
        {"Sid": "BrokerOwnsAuthorizationRecords", "Effect": "Deny", "Principal": "*", "Action": "s3:PutObject", "Resource": f"arn:aws:s3:::{BUCKET}/request-audit-v1/records/*", "Condition": {"ArnNotEquals": {"aws:PrincipalArn": SIGNER}}},
        {"Sid": "NoBrokerEvidenceDestruction", "Effect": "Deny", "Principal": {"AWS": SIGNER}, "Action": ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:BypassGovernanceRetention", "s3:PutObjectRetention", "s3:PutObjectLegalHold"], "Resource": f"arn:aws:s3:::{BUCKET}/request-audit-v1/*"},
    ])
    return policy


def image(value, browser=False):
    repository = "oxcrawl-browser" if browser else "oxcrawl"
    if not re.fullmatch(rf"{ACCOUNT}\.dkr\.ecr\.{REGION}\.amazonaws\.com/{repository}@sha256:[0-9a-f]{{64}}", value):
        raise ValueError("pin an image digest in the exact regional repository")
    return value


def client_task(task, endpoint, secret, worker_image, browser_image):
    result = {k: copy.deepcopy(v) for k, v in task.items() if k not in READ_ONLY}
    if result.get("taskRoleArn") != WORKER or result.get("family") not in {"oxcrawl-worker", "oxcrawl-browser"}:
        raise ValueError("unexpected worker role/family")
    expected = {"admit", "fetch-0", "fetch-1"} if result["family"] == "oxcrawl-worker" else {"browser"}
    if {c["name"] for c in result["containerDefinitions"]} != expected:
        raise ValueError("unexpected container membership")
    for container in result["containerDefinitions"]:
        container["image"] = image(browser_image, True) if container["name"] == "browser" else image(worker_image)
        if container["name"] == "admit":
            continue
        settings = {e["name"]: e["value"] for e in container.get("environment", [])}
        if settings.get("OXCRAWL_KMS_KEY_ARN") != KEY or settings.get("OXCRAWL_IO_POLICY") != "migration":
            raise ValueError("unexpected key or I/O release policy")
        if any(s["name"].startswith(("OXCRAWL_KMS_", "OXCRAWL_SIGNER_")) for s in container.get("secrets", [])):
            raise ValueError("conflicting secret-backed signing settings")
        key = settings["OXCRAWL_KMS_PUBLIC_KEY"]
        identity = settings["OXCRAWL_KMS_SIGNER_IDENTITY"]
        if len(base64.b64decode(key, validate=True)) != 32 or identity != "https://oxcrawl.com/":
            raise ValueError("unexpected public signing identity")
        for name in list(settings):
            if name.startswith(("OXCRAWL_KMS_", "OXCRAWL_SIGNER_")):
                del settings[name]
        # Legacy fetch tasks enabled optional polling/kernel TLS. The isolated
        # signer rollout uses ordinary rings until separately measured.
        settings.update({"OXCRAWL_SQPOLL": "0", "OXCRAWL_KTLS": "0"})
        settings.update({"OXCRAWL_SIGNER_URL": endpoint, "OXCRAWL_SIGNER_KEY_ID": KEY,
                         "OXCRAWL_SIGNER_PUBLIC_KEY": key, "OXCRAWL_SIGNER_IDENTITY": identity})
        container["environment"] = [{"name": k, "value": v} for k, v in sorted(settings.items())]
        container.setdefault("secrets", []).append({"name": "OXCRAWL_SIGNER_TOKEN", "valueFrom": secret})
    return result


def signer_task(worker, pinned_image, secret, signer_instance, pd_endpoints):
    source = next(c for c in worker["containerDefinitions"] if c["name"] == "fetch-0")
    settings = {e["name"]: e["value"] for e in source["environment"]}
    env = {name: settings[name] for name in ["OXCRAWL_KMS_KEY_ARN", "OXCRAWL_KMS_PUBLIC_KEY", "OXCRAWL_KMS_SIGNER_IDENTITY"]}
    env.update({"OXCRAWL_KMS_EXPECTED_ROLE_ARN": SIGNER, "OXCRAWL_IO_POLICY": "migration",
                "OXCRAWL_SIGNING_REGION": REGION, "OXCRAWL_SIGNING_WORKSPACE_RPS": "32", "OXCRAWL_TIKV_PD": pd_endpoints,
                "OXCRAWL_S3_BUCKET": BUCKET, "OXCRAWL_S3_REGION": REGION, "AWS_CHECKSUM_ALGORITHM": "sha256"})
    # Preserve an existing immutable regional contract; never silently create one for legacy state.
    for name in ["OXCRAWL_CLUSTER_REGION", "OXCRAWL_PARTITIONS", "OXCRAWL_PARTITIONS"]:
        if name in settings: env[name] = settings[name]
    return {"family": "oxcrawl-request-signer", "networkMode": "awsvpc", "requiresCompatibilities": ["EC2"],
            "taskRoleArn": SIGNER, "executionRoleArn": EXECUTION,
            "placementConstraints": [{"type": "memberOf", "expression": f"ec2InstanceId == {signer_instance}"}],
            "containerDefinitions": [{"name": "signer", "image": image(pinned_image), "essential": True,
                "entryPoint": ["/usr/local/bin/oxcrawl-worker"], "command": ["signing-broker", "--bind", "0.0.0.0:8090"],
                "cpu": 1024, "memory": 2048, "user": "65532:65532", "readonlyRootFilesystem": True,
                "ulimits": [{"name":"memlock","softLimit":16777216,"hardLimit":16777216},{"name":"nofile","softLimit":1024,"hardLimit":1024}],
                "privileged": False, "linuxParameters": {"capabilities": {"drop": ["ALL"]}, "initProcessEnabled": True},
                "environment": [{"name": k, "value": v} for k, v in sorted(env.items())],
                "secrets": [{"name": "OXCRAWL_SIGNING_BROKER_TOKEN", "valueFrom": secret}],
                "portMappings": [{"containerPort": 8090, "protocol": "tcp"}],
                "healthCheck": {"command": ["CMD", "/usr/local/bin/oxcrawl-worker", "health", "--url", "http://127.0.0.1:8090/health"], "interval": 15, "timeout": 5, "retries": 3, "startPeriod": 30},
                "logConfiguration": {"logDriver": "awslogs", "options": {"awslogs-region": REGION, "awslogs-group": "/oxcrawl/request-signer", "awslogs-stream-prefix": "signer"}},
            }]}


def render(capture, parameters):
    manifest = json.loads((capture / "manifest.json").read_text())
    def load(name):
        data = (capture / f"{name}.json").read_bytes()
        if manifest[name] != {"sha256": hashlib.sha256(data).hexdigest(), "ok": True}:
            raise ValueError("capture integrity check failed")
        return json.loads(data)
    params = parameters
    expected = {"endpoint", "token_secret_arn", "signer_instance_id", "pd_endpoints", "worker_image", "browser_image"}
    if set(params) - expected - {"unverified_prerequisites", "private_ca_der", "transport_mode"} or expected - set(params):
        raise ValueError("unexpected deployment parameters; never supply a plaintext token")
    endpoint = urlsplit(params["endpoint"])
    if endpoint.scheme != "https" or not endpoint.hostname or endpoint.username or endpoint.password or endpoint.query or endpoint.fragment or endpoint.path != "/v1/sign" or endpoint.port not in (None, 443):
        raise ValueError("use the reviewed private HTTPS signer endpoint on port 443")
    secret = params["token_secret_arn"]
    if not re.fullmatch(rf"arn:aws:secretsmanager:{REGION}:{ACCOUNT}:secret:[A-Za-z0-9/_+=.@-]+", secret):
        raise ValueError("token must be an exact regional Secrets Manager reference")
    instance = params["signer_instance_id"]
    if not re.fullmatch(r"i-[0-9a-f]{17}", instance) or instance == SOURCE_INSTANCE:
        raise ValueError("signer must use a different dedicated EC2 host")
    metadata = load("key")["KeyMetadata"]
    if any(metadata.get(k) != v for k,v in {"Arn":KEY, "Origin":"AWS_KMS", "KeySpec":"ECC_NIST_EDWARDS25519", "KeyUsage":"SIGN_VERIFY", "KeyState":"Enabled", "MultiRegion":False}.items()):
        raise ValueError("captured key differs from reviewed non-exportable regional key")
    if load("key-grants")["Grants"]: raise ValueError("existing grants need individual review")
    worker = load("worker-task")["taskDefinition"]
    browser = load("browser-task")["taskDefinition"]
    pd = params["pd_endpoints"]
    if not pd or len(pd) > 2048: raise ValueError("missing private regional PD endpoint inventory")
    blockers = []
    data = load("data-task")["taskDefinition"]
    if any("127.0.0.1" in arg for c in data["containerDefinitions"] if c["name"] in {"pd","tikv"} for arg in c.get("command", [])):
        blockers.append("Current PD/TiKV listen only on the original host loopback. A separate reviewed TLS access path is required before deployment; do not expose or restart data services.")
    blockers.extend(params.get("unverified_prerequisites", []))
    policies = {
        "kms-key-policy.json": key_policy(), "signer-role-trust.json": trust(), "signer-execution-trust.json": trust(),
        "signer-runtime-policy.json": signer_policy(),
        "worker-evidence-policy.json": worker_policy(load("sign-policy")["PolicyDocument"]),
        "audit-bucket-policy.json": bucket_policy(json.loads(load("bucket-policy")["Policy"])),
        "key-admin-policy.json": document([{"Effect":"Allow","Action":ADMIN_ACTIONS,"Resource":KEY}, {"Effect":"Deny","Action":["kms:Sign","kms:CreateGrant","kms:ScheduleKeyDeletion"],"Resource":KEY}]),
        "key-admin-trust.json": document([{"Effect":"Allow","Principal":{"AWS":ROOT},"Action":"sts:AssumeRole","Condition":{"Bool":{"aws:MultiFactorAuthPresent":"true"}}}]),
        "signer-execution-policy.json": document([
            {"Effect":"Allow","Action":"ecr:GetAuthorizationToken","Resource":"*"},
            {"Effect":"Allow","Action":["ecr:BatchGetImage","ecr:GetDownloadUrlForLayer"],"Resource":f"arn:aws:ecr:{REGION}:{ACCOUNT}:repository/oxcrawl"},
            {"Effect":"Allow","Action":["logs:CreateLogStream","logs:PutLogEvents"],"Resource":f"arn:aws:logs:{REGION}:{ACCOUNT}:log-group:/oxcrawl/request-signer:*"},
            {"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":secret},
        ]),
        "client-execution-secret-policy.json": document([{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":secret}]),
        "deploy-role-deny-signer.json": document([
            {"Effect":"Deny","Action":"iam:PassRole","Resource":[SIGNER,EXECUTION,ADMIN]},
            {"Effect":"Deny","Action":["ecs:UpdateService","ecs:DeleteService","ecs:ExecuteCommand"],"Resource":f"arn:aws:ecs:{REGION}:{ACCOUNT}:service/oxcrawl-signing/oxcrawl-request-signer"},
            {"Effect":"Deny","Action":"ssm:SendCommand","Resource":f"arn:aws:ec2:{REGION}:{ACCOUNT}:instance/{instance}"},
        ]),
    }
    policies["worker-task.json"] = client_task(worker, params["endpoint"], secret, params["worker_image"], params["browser_image"])
    policies.update(audit_artifacts())
    policies["browser-task.json"] = client_task(browser, params["endpoint"], secret, params["worker_image"], params["browser_image"])
    policies["signer-task.json"] = signer_task(worker, params["worker_image"], secret, instance, pd)
    if params.get("transport_mode", "internal-alb") == "dedicated-host-tls":
        ca = params.get("private_ca_der", "")
        if not ca or len(ca)>8192 or not base64.b64decode(ca,validate=True):
            raise ValueError("dedicated host TLS requires a pinned broker CA")
        for name in ["worker-task.json", "browser-task.json"]:
            for container in policies[name]["containerDefinitions"]:
                if container["name"] != "admit":
                    container["environment"].append({"name":"OXCRAWL_SIGNER_CA_DER", "value":ca})
        target = policies["signer-task.json"]
        target["networkMode"] = "host"
        container = target["containerDefinitions"][0]
        container["command"][-1] = "127.0.0.1:8090"
        container["portMappings"][0]["hostPort"] = 8090
        container["dockerSecurityOptions"] = ["no-new-privileges"]
        container["extraHosts"] = [{"hostname":n,"ipAddress":"127.0.0.1"} for n in ["oxcrawl-pd-0.oxcrawl-pd", "oxcrawl-tikv-0.oxcrawl-tikv"]]
    elif params.get("transport_mode", "internal-alb") != "internal-alb":
        raise ValueError("unsupported signing transport mode")
    policies["review.json"] = {"status":"review_only_not_approved_for_deployment", "region":REGION, "key_arn":KEY,
        "private_key_exported":False, "baseline_tasks":{n:load(f"{n}-task")["taskDefinition"]["taskDefinitionArn"] for n in ["worker","browser","web","gateway","data"]},
        "blockers":blockers, "required_evidence":["dedicated signer host and private TLS/SG reachability", "PD and advertised TiKV TLS access", "real-container mandatory ring capability and syscall checks", "pinned image wire/cancellation/fencing/failover tests", "configuration and recoverable data backup", "CloudTrail KMS Sign logging and alarm delivery", "explicit migration-mode rollout approval"]}
    return policies


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--capture", type=Path, required=True)
    parser.add_argument("--parameters", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    artifacts = render(args.capture, json.loads(args.parameters.read_text()))
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, artifact in artifacts.items():
        fd = os.open(args.output/name, os.O_CREAT|os.O_EXCL|os.O_WRONLY, 0o600)
        with os.fdopen(fd,"w") as output: json.dump(artifact, output, indent=2); output.write("\n")
    print(json.dumps({"output":str(args.output),"files":len(artifacts),"status":"review_only","blockers":len(artifacts["review.json"]["blockers"])}))


if __name__ == "__main__": main()
