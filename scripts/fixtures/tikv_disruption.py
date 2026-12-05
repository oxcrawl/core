#!/usr/bin/env python3
"""Interrupt one store in the disposable loopback TiKV test fixture."""
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from urllib.error import URLError
from urllib.request import build_opener, ProxyHandler


LOOPBACK = re.compile(r"127\.0\.0\.1:[0-9]{1,5}")
CONTAINER_ID = re.compile(r"[0-9a-f]{64}")
HTTP = build_opener(ProxyHandler({}))


def pd_json(pd, api):
    with HTTP.open(f"http://{pd}/pd/api/v1/{api}", timeout=2) as response:
        return json.load(response)


def wait_for_state(read, predicate, description):
    deadline = time.monotonic() + 60
    last = None
    while time.monotonic() < deadline:
        try:
            last = read()
            if last and predicate(last):
                return last
        except (URLError, TimeoutError) as error:
            last = str(error)
        time.sleep(0.2)
    raise RuntimeError(f"Timed out waiting for {description}. Last observation {last}")


def leader_store(region_state):
    return (region_state.get("leader") or {}).get("store_id")


def voters(region_state):
    return {
        peer["store_id"] for peer in region_state["peers"]
        if peer.get("role_name", "Voter") == "Voter" and peer.get("role", 0) == 0
    }


def all_replicas_ready(state):
    members = voters(state)
    return (
        len(members) == 3 and leader_store(state) in members
        and not state.get("pending_peers") and not state.get("down_peers")
    )


def main(action, key=None):
    pd = os.environ["OXCRAWL_TEST_TIKV_PD"]
    runtime = os.environ["OXCRAWL_TEST_TIKV_DISRUPTION_RUNTIME"]
    if not LOOPBACK.fullmatch(pd) or runtime not in {"podman", "docker"}:
        raise ValueError("Expected the disposable loopback PD and container runtime")
    path = Path(os.environ["OXCRAWL_TEST_TIKV_DISRUPTION_STORES"])
    stores = dict(line.split("\t") for line in path.read_text().splitlines())
    expected = 1 if action == "restart" else 3
    if len(stores) != expected or len(set(stores.values())) != expected:
        raise ValueError(f"Expected {expected} distinct fixture stores")
    if any(not LOOPBACK.fullmatch(address) or not CONTAINER_ID.fullmatch(container)
           for address, container in stores.items()):
        raise ValueError("Invalid fixture store mapping")

    if action == "restart":
        container = next(iter(stores.values()))
        subprocess.run([runtime, "kill", "--signal", "KILL", container], check=True, timeout=15)
        subprocess.run([runtime, "start", container], check=True, timeout=15)
        return

    if action == "ready":
        regions = wait_for_state(
            lambda: pd_json(pd, "regions")["regions"],
            lambda states: all(all_replicas_ready(state) for state in states),
            "three healthy voters in each fixture Region",
        )
        print(f"TiKV fixture has three healthy voters per Region across {len(regions)} Regions", flush=True)
        return

    if not key or not re.fullmatch(r"[0-9a-f]+", key):
        raise ValueError("Expected the admitted lease key in encoded hexadecimal form")
    lease_region = f"region/key/{key}?format=hex"
    before = pd_json(pd, lease_region)
    if not before or not all_replicas_ready(before):
        raise ValueError("Expected three healthy voters for the committed lease")
    leader = leader_store(before)
    registered = {
        record["store"]["id"]: record["store"]["address"]
        for record in pd_json(pd, "stores")["stores"]
    }
    # The leader and its peers must be containers started by this fixture.
    if {registered.get(peer) for peer in voters(before)} != stores.keys():
        raise ValueError("The Region replicas do not match the disposable containers")
    container = stores[registered[leader]]
    subprocess.run([runtime, "kill", "--signal", "KILL", container], check=True, timeout=15)
    survivors = voters(before) - {leader}
    after = wait_for_state(
        lambda: pd_json(pd, lease_region),
        lambda state: state["id"] == before["id"] and leader_store(state) in survivors,
        "a new leader of the committed Region",
    )
    print(f"TiKV fixture Region {before['id']} changed leader from store {leader} "
          f"to store {leader_store(after)}", flush=True)


if __name__ == "__main__":
    arguments = sys.argv[1:]
    if arguments in (["ready"], ["restart"]) or (len(arguments) == 2 and arguments[0] == "failover"):
        main(*arguments)
    else:
        raise SystemExit(f"Usage: {sys.argv[0]} <ready|restart|failover ENCODED_KEY>")
