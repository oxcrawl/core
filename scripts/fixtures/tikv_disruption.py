#!/usr/bin/env python3
"""Interrupt a TiKV store or PD member in the disposable loopback fixture."""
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


def wait_for_state(read, predicate, description, *, timeout=60):
    deadline = time.monotonic() + timeout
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


def fixture_members(env_name, expected):
    path = Path(os.environ[env_name])
    members = dict(line.split("\t") for line in path.read_text().splitlines())
    if len(members) != expected or len(set(members.values())) != expected:
        raise ValueError(f"Expected {expected} distinct fixture containers in {path}")
    if any(not LOOPBACK.fullmatch(address) or not CONTAINER_ID.fullmatch(container)
           for address, container in members.items()):
        raise ValueError("Invalid fixture member mapping")
    return members


def pd_membership(addresses):
    for address in addresses:
        try:
            membership = pd_json(address, "members")
            if membership.get("leader"):
                return membership
        except (URLError, TimeoutError):
            continue
    return None


def pd_member_address(member):
    urls = member["client_urls"]
    if len(urls) != 1 or not urls[0].startswith("http://"):
        raise ValueError("Expected one HTTP client address per fixture PD member")
    return urls[0].removeprefix("http://")


def disrupt_pd(runtime, addresses):
    containers = fixture_members("OXCRAWL_TEST_TIKV_DISRUPTION_PD_MEMBERS", 3)
    if set(addresses) != containers.keys():
        raise ValueError("PD endpoints do not match the disposable containers")
    before = pd_membership(addresses)
    if not before or {pd_member_address(member) for member in before["members"]} != containers.keys():
        raise ValueError("Expected three registered PD members before leader failure")
    cluster_id = before["header"]["cluster_id"]
    leader = pd_member_address(before["leader"])
    subprocess.run([runtime, "kill", "--signal", "KILL", containers[leader]], check=True, timeout=15)
    survivors = [address for address in addresses if address != leader]
    after = wait_for_state(
        lambda: pd_membership(survivors),
        lambda state: state["header"]["cluster_id"] == cluster_id
        and pd_member_address(state["leader"]) in survivors,
        "a new leader of the original PD cluster",
    )
    print(f"PD fixture changed leader from {before['leader']['name']} "
          f"to {after['leader']['name']}", flush=True)


def restart_store(runtime, container, status_address):
    if not LOOPBACK.fullmatch(status_address):
        raise ValueError("Expected a disposable loopback TiKV status endpoint")

    def running():
        state = subprocess.check_output(
            [runtime, "inspect", "--format", "{{.State.Running}}", container],
            text=True, timeout=5,
        ).strip()
        return state == "true"

    def status_ready():
        if not running():
            raise RuntimeError("TiKV exited during fixture restart before becoming ready")
        with HTTP.open(f"http://{status_address}/status", timeout=2) as response:
            return response.status == 200

    try:
        subprocess.run([runtime, "kill", "--signal", "KILL", container], check=True, timeout=15)
        # Wait for the container's init and its threads to exit before restarting
        # against the same volume. A successful signal request is not an exit barrier.
        exit_code = subprocess.check_output(
            [runtime, "wait", container], text=True, timeout=15,
        ).strip()
        if exit_code != "137":
            raise RuntimeError(f"Expected TiKV to exit from SIGKILL, got status {exit_code!r}")
        subprocess.run([runtime, "start", container], check=True, timeout=15)
        wait_for_state(status_ready, bool, "the restarted TiKV status endpoint", timeout=30)
    except (RuntimeError, subprocess.SubprocessError):
        try:
            subprocess.run([runtime, "logs", "--tail", "30", container], stdout=sys.stderr,
                           check=False, timeout=5)
        except (OSError, subprocess.SubprocessError) as error:
            print(f"Could not read TiKV fixture logs: {error}", file=sys.stderr)
        raise
    print(f"TiKV fixture confirmed SIGKILL exit and status recovery at {status_address}", flush=True)


def main(action, key=None):
    addresses = os.environ["OXCRAWL_TEST_TIKV_PD"].split(",")
    runtime = os.environ["OXCRAWL_TEST_TIKV_DISRUPTION_RUNTIME"]
    if not all(LOOPBACK.fullmatch(address) for address in addresses) or runtime not in {"podman", "docker"}:
        raise ValueError("Expected disposable loopback PD endpoints and a container runtime")
    if action == "pd-failover":
        disrupt_pd(runtime, addresses)
        return
    pd = addresses[0]
    stores = fixture_members("OXCRAWL_TEST_TIKV_DISRUPTION_STORES", 1 if action == "restart" else 3)

    if action == "restart":
        container = next(iter(stores.values()))
        restart_store(runtime, container, os.environ["OXCRAWL_TEST_TIKV_STATUS"])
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
    if arguments in (["ready"], ["restart"], ["pd-failover"]) or (len(arguments) == 2 and arguments[0] == "failover"):
        main(*arguments)
    else:
        raise SystemExit(f"Usage: {sys.argv[0]} <ready|restart|failover ENCODED_KEY|pd-failover>")
