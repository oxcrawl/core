#!/usr/bin/env python3
"""Read-only AWS capture for signed-crawl rollout review. Never updates a resource."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from production import config

REGION = config.region
ACCOUNT = config.account
CLUSTER = "oxcrawl"
SERVICES = ["oxcrawl-worker", "oxcrawl-browser", "oxcrawl-gateway", "oxcrawl-web", "oxcrawl-data"]


def aws(*args):
    result = subprocess.run(["aws", *args, "--region", REGION, "--output", "json", "--no-cli-pager"], capture_output=True, text=True, timeout=60)
    if result.returncode:
        # AWS stderr can include request context. Keep it in the private capture only.
        raise RuntimeError(f"read-only AWS command failed: {args[0]} {args[1]}")
    return json.loads(result.stdout) if result.stdout.strip() else {}


def capture(directory):
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    os.chmod(directory, 0o700)
    manifest = {"account": ACCOUNT, "region": REGION, "cluster": CLUSTER, "resources": {}, "services": []}

    def save(name, data):
        raw = (json.dumps(data, indent=2, sort_keys=True) + "\n").encode()
        path = directory / name
        descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "wb") as output:
            output.write(raw)
        manifest["resources"][name] = hashlib.sha256(raw).hexdigest()

    caller = aws("sts", "get-caller-identity")
    if caller["Account"] != ACCOUNT:
        raise RuntimeError("AWS account differs from reviewed deployment")
    result = aws("ecs", "describe-services", "--cluster", CLUSTER, "--services", *SERVICES)
    if result.get("failures") or len(result["services"]) != len(SERVICES):
        raise RuntimeError("expected service set not found")
    save("services-before.json", result)
    for service in result["services"]:
        task = aws("ecs", "describe-task-definition", "--task-definition", service["taskDefinition"])
        save(service["serviceName"] + "-task-before.json", task)
        manifest["services"].append({"name": service["serviceName"], "task": service["taskDefinition"], "desired": service["desiredCount"], "running": service["runningCount"], "images": {c["name"]: c["image"] for c in task["taskDefinition"]["containerDefinitions"]}})
    save("worker-role-before.json", aws("iam", "get-role", "--role-name", "oxcrawl-worker-regional-s3"))
    save("worker-policy-before.json", aws("iam", "get-role-policy", "--role-name", "oxcrawl-worker-regional-s3", "--policy-name", "RegionalResultObjects"))
    save("bucket-versioning-before.json", aws("s3api", "get-bucket-versioning", "--bucket", config.results_bucket))
    save("instance-before.json", aws("ec2", "describe-instances", "--instance-ids", config.source_instance))
    save("snapshots-before.json", aws("ec2", "describe-snapshots", "--owner-ids", ACCOUNT, "--filters", "Name=volume-id,Values=" + ",".join(config.snapshot_volumes)))
    path = directory / "manifest.json"
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(descriptor, "w") as output:
        json.dump(manifest, output, indent=2)
        output.write("\n")
    print(json.dumps({"directory": str(directory), "account": ACCOUNT, "region": REGION, "services": [{"name": s["name"], "task": s["task"], "running": s["running"]} for s in manifest["services"]]}))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--directory", type=Path, required=True)
    capture(parser.parse_args().directory.resolve())
