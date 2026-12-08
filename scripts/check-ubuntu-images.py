#!/usr/bin/env python3
"""Reject unreviewed build stages and floating Ubuntu runner labels."""
from pathlib import Path
import re
import sys

ROOT = Path(__file__).resolve().parents[1]
STAGES = {
    "deploy/tikv/Dockerfile.pd": ['docker.io/pingcap/pd@sha256:424e896800e42e1b7eb585b604c8daa3454110d0f0df5ab41f7c5f49164d3aef AS upstream', 'ubuntu:26.04'],
    "deploy/tikv/Dockerfile.tikv": ['docker.io/pingcap/tikv@sha256:ab84580b6795868940231aa778a34b082d19e4417e6d66f755c609bebdbbfd69 AS upstream', 'ubuntu:26.04'],
    "Dockerfile": ['${CORE_BUILD_IMAGE} AS toolchain', 'toolchain AS build', '${WORKER_BUILD_IMAGE} AS release-binary', '${CORE_BUILD_IMAGE}'],
    "Dockerfile.browser": ['${CORE_BUILD_IMAGE} AS build', '${WORKER_BUILD_IMAGE} AS release-binary', '${CORE_BUILD_IMAGE}'],
    "deploy/aws/security/Dockerfile.overlay": ['${BASE_IMAGE}'],
    "deploy/aws/signing/Dockerfile.browser": ['${WORKER_IMAGE} AS worker', '${BROWSER_IMAGE}'],
}

def main():
    errors = []
    for path in ROOT.rglob("Dockerfile*"):
        if not path.is_file() or any(p in {".git", "target", "third_party"} for p in path.relative_to(ROOT).parts):
            continue
        name = path.relative_to(ROOT).as_posix()
        stages = re.findall(r"^[ \t]*FROM[ \t]+(.+?)[ \t]*$", path.read_text(), re.I | re.M)
        if name not in STAGES or stages != STAGES[name]:
            errors.append(f"{name}: unexpected Dockerfile stages: {stages}")
        expected_args = {"CORE_BUILD_IMAGE": "ubuntu:26.04", "WORKER_BUILD_IMAGE": "build"}
        for key, value in expected_args.items():
            if any("${" + key + "}" in stage for stage in stages):
                args = re.findall(rf"^ARG {key}=(\S+)$", path.read_text(), re.M)
                if args != [value]:
                    errors.append(f"{name}: {key} must default to {value}")
    for name in STAGES:
        if not (ROOT / name).is_file():
            errors.append(f"{name}: Dockerfile missing")
    for path in sorted((ROOT / ".github/workflows").glob("*.y*ml")):
        for label in re.findall(r"\bubuntu-(?:latest|[0-9]+\.[0-9]+)", path.read_text()):
            if label != "ubuntu-26.04":
                errors.append(f"{path.name}: use ubuntu-26.04 instead of {label}")
    if errors:
        sys.exit("\n".join(errors))


if __name__ == "__main__":
    main()
