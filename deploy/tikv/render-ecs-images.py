#!/usr/bin/env python3
"""Render a Tokyo data task with verified Ubuntu PD and TiKV image digests."""

import argparse
import json
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "aws"))
from production import config

REGISTRY = re.escape(config.registry + "/")
DESCRIBE_ONLY = {
    "taskDefinitionArn", "revision", "status", "requiresAttributes",
    "compatibilities", "registeredAt", "registeredBy", "deregisteredAt",
}


def render(task, images):
    if task["family"] != "oxcrawl-data" or task["networkMode"] != "host":
        raise ValueError("Expected the Tokyo host-networked oxcrawl-data task")
    containers = {container["name"]: container for container in task["containerDefinitions"]}
    if len(task["containerDefinitions"]) != 3 or containers.keys() != {"pd", "tikv", "postgres"}:
        raise ValueError("Unexpected data task container set")
    for name, image in images.items():
        if not re.fullmatch(REGISTRY + r"[a-z0-9][a-z0-9._/-]*@sha256:[a-f0-9]{64}", image):
            raise ValueError(f"{name} requires a verified Tokyo ECR digest")
        if containers[name].get("entryPoint") != [f"/{name}-server"]:
            raise ValueError(f"Unexpected {name} entrypoint")
        containers[name]["image"] = image
    pd_health = (
        "exec 3<>/dev/tcp/127.0.0.1/2379; "
        "printf 'GET /health HTTP/1.0\\r\\nHost: localhost\\r\\n\\r\\n' >&3; "
        """grep -Eq '"health"[[:space:]]*:[[:space:]]*(true|"true")[[:space:]]*[,}]' <&3"""
    )
    containers["pd"]["healthCheck"] = {
        "command": ["CMD", "bash", "-ec", pd_health],
        "interval": 5,
        "timeout": 3,
        "retries": 3,
        "startPeriod": 30,
    }
    dependencies = containers["tikv"].get("dependsOn", [])
    pd_dependency = {"containerName": "pd", "condition": "HEALTHY"}
    containers["tikv"]["dependsOn"] = [
        dependency for dependency in dependencies if dependency["containerName"] != "pd"
    ] + [pd_dependency]
    return {key: value for key, value in task.items() if key not in DESCRIBE_ONLY}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pd-image", required=True)
    parser.add_argument("--tikv-image", required=True)
    args = parser.parse_args()
    try:
        task = render(json.load(sys.stdin)["taskDefinition"], {"pd": args.pd_image, "tikv": args.tikv_image})
    except (KeyError, ValueError) as error:
        parser.error(str(error))
    print(json.dumps(task, indent=2))
