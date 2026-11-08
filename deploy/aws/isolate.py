#!/usr/bin/env python3
"""Reapply egress rejects for crawl4rs containers.

Default policy stays accept. Worker packets to the public internet are not
matched. Only IMDS, local admin ports, and data-plane egress are rejected.
"""

import json
import os
import subprocess
import sys

ROLES = {
    "worker": "worker",
    "web": "web",
    "gateway": "gateway",
    "pd": "data",
    "tikv": "data",
    "postgres": "data",
}

IMDS = [
    "ip daddr 169.254.169.254",
    "ip daddr 169.254.170.2",
    "ip6 daddr fd00:ec2::254",
]

LOCAL = {
    "worker": ["tcp dport { 5432, 8080 }"],
    "web": ["tcp dport { 5432, 8081, 2379, 2380, 20160, 20180 }"],
    "gateway": ["tcp dport { 2379, 2380, 20160, 20180 }"],
}


def containers():
    raw = subprocess.check_output(
        ["docker", "ps", "--format", "{{.ID}}"], text=True
    )
    found = []
    for cid in raw.split():
        info = json.loads(
            subprocess.check_output(["docker", "inspect", cid], text=True)
        )[0]
        labels = info["Config"].get("Labels") or {}
        role = labels.get("com.amazonaws.ecs.container-name")
        if role not in ROLES:
            continue
        pid = info["State"]["Pid"]
        if not pid:
            continue
        cgroup = open(f"/proc/{pid}/cgroup", encoding="utf-8").read().strip()
        path = cgroup.split(":", 2)[-1].strip("/")
        parts = [part for part in path.split("/") if part]
        if not parts:
            continue
        found.append((ROLES[role], parts))
    return found


def render(found):
    lines = [
        "table inet crawl4rs {",
        "  chain output {",
        "    type filter hook output priority filter; policy accept;",
    ]
    for role, parts in found:
        # nftables 1.0.4 resolves the cgroup only when the string is the
        # full path under /sys/fs/cgroup and level is that path's depth.
        level = len(parts)
        scope = "/".join(parts)
        match = f'socket cgroupv2 level {level} "{scope}"'
        for expr in IMDS:
            lines.append(f"    {match} {expr} counter reject")
        for expr in LOCAL.get(role, []):
            lines.append(f"    {match} ip daddr 127.0.0.0/8 {expr} counter reject")
            lines.append(f"    {match} ip6 daddr ::1 {expr} counter reject")
        if role == "data":
            lines.append(f"    {match} ip daddr != 127.0.0.0/8 counter reject")
            lines.append(f"    {match} ip6 daddr != ::1 counter reject")
    lines.append("  }")
    lines.append("}")
    return "\n".join(lines) + "\n"


def apply():
    found = containers()
    subprocess.run(["nft", "delete", "table", "inet", "crawl4rs"], check=False)
    if not found:
        print("no crawl4rs containers; table removed", flush=True)
        return
    rules = render(found)
    subprocess.run(["nft", "-f", "-"], input=rules, text=True, check=True)
    print(f"applied {len(found)} containers", flush=True)


def main():
    apply()
    if "--once" in sys.argv:
        return
    proc = subprocess.Popen(
        [
            "docker",
            "events",
            "--filter",
            "type=container",
            "--filter",
            "event=start",
            "--filter",
            "event=die",
            "--format",
            "{{.Status}}",
        ],
        stdout=subprocess.PIPE,
        text=True,
    )
    assert proc.stdout is not None
    for _line in proc.stdout:
        try:
            apply()
        except subprocess.CalledProcessError as exc:
            print(f"apply failed: {exc}", file=sys.stderr, flush=True)


if __name__ == "__main__":
    os.environ["PYTHONUNBUFFERED"] = "1"
    main()
