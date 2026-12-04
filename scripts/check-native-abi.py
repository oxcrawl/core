#!/usr/bin/env python3
"""Check the worker's required glibc versions against its recorded build baseline."""

import argparse
import os
from pathlib import Path
import re
import subprocess
import sys

VERSION = r"[0-9]+\.[0-9]+(?:\.[0-9]+)?"
GLIBC_ABI_FEATURES = {"GLIBC_ABI_DT_RELR": "2.36"}


def version_key(version):
    parts = tuple(map(int, version.split(".")))
    return parts + (0,) * (3 - len(parts))


def required_glibc(version_info):
    needs = re.search(r"^Version needs section [^\n]*\n(.*?)(?=^Version |\Z)", version_info,
                      flags=re.MULTILINE | re.DOTALL)
    requirements = []
    for label, flags in re.findall(r"Name: (GLIBC_\S+)\s+Flags: (.*?)\s+Version:",
                                   needs[1] if needs else ""):
        if "WEAK" in flags.split():
            # The loader permits missing weak versions.
            continue
        version = label.removeprefix("GLIBC_")
        if not re.fullmatch(VERSION, version):
            version = GLIBC_ABI_FEATURES.get(label)
            if version is None:
                raise ValueError(f"Unknown glibc ABI requirement {label}")
        requirements.append(version)
    if not requirements:
        raise ValueError("Worker has no required glibc versions in its ELF version needs")
    return max(requirements, key=version_key)


def check_abi(worker, build_info):
    lines = [line for line in build_info.read_text().splitlines() if line.startswith("builder_libc:")]
    baseline = re.fullmatch(rf"builder_libc: glibc ({VERSION})", lines[0]) if len(lines) == 1 else None
    if not baseline:
        raise ValueError("Expected one glibc version in the build record")
    available = baseline[1]
    version_info = subprocess.check_output(
        ["readelf", "--wide", "--version-info", "--", str(worker)],
        env=dict(os.environ, LC_ALL="C"), text=True,
    )
    required = required_glibc(version_info)
    if version_key(required) > version_key(available):
        raise ValueError(f"Worker requires glibc {required}, above build baseline {available}")
    return required


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("worker", type=Path)
    parser.add_argument("build_info", type=Path)
    args = parser.parse_args()
    try:
        print(f"required_glibc: {check_abi(args.worker, args.build_info)}")
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        print(f"Native ABI check failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
