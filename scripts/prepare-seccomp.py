#!/usr/bin/env python3
"""Allow the three io_uring syscalls in a reviewed deny-default OCI seccomp profile."""
import argparse
import copy
import json
import os
from pathlib import Path

RING_SYSCALLS = {"io_uring_setup", "io_uring_enter", "io_uring_register"}
DENY_DEFAULT_ACTIONS = {
    "SCMP_ACT_ERRNO",
    "SCMP_ACT_KILL",
    "SCMP_ACT_KILL_PROCESS",
    "SCMP_ACT_KILL_THREAD",
}


def prepare(baseline):
    if baseline.get("defaultAction") not in DENY_DEFAULT_ACTIONS:
        raise ValueError("baseline must deny unlisted syscalls")
    result = copy.deepcopy(baseline)
    rules = []
    for rule in result["syscalls"]:
        names = [name for name in rule["names"] if name not in RING_SYSCALLS]
        if names:
            rules.append({**rule, "names": names})
    rules.append({"names": sorted(RING_SYSCALLS), "action": "SCMP_ACT_ALLOW", "args": []})
    result["syscalls"] = rules
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = prepare(json.loads(args.baseline.read_text(encoding="utf-8")))
        descriptor = os.open(args.output, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as output:
            json.dump(result, output, indent=2)
            output.write("\n")
    except (AttributeError, KeyError, OSError, TypeError, ValueError):
        parser.exit(1, "Could not prepare seccomp profile. Use a valid deny-default baseline and a new output file.\n")


if __name__ == "__main__":
    main()
