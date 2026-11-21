"""Freeze, run and summarize the local 100k paired acquisition benchmark."""

import argparse
import asyncio
import csv
import ctypes
import ctypes.util
import fcntl
import hashlib
import json
import os
import random
import sqlite3
import tempfile
import time
from contextlib import ExitStack, closing
from pathlib import Path


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def freeze(args):
    psl = ctypes.CDLL(ctypes.util.find_library("psl"))
    psl.psl_load_file.argtypes = [ctypes.c_char_p]
    psl.psl_load_file.restype = ctypes.c_void_p
    psl.psl_registrable_domain.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    psl.psl_registrable_domain.restype = ctypes.c_char_p
    ctx = psl.psl_load_file(os.fsencode(args.psl))
    if not ctx:
        raise ValueError("could not load frozen public suffix list")
    seen = set()
    strata = [[] for _ in range(10)]
    with args.ranks.open() as stream:
        for expected, (rank, name) in enumerate(csv.reader(stream), 1):
            if int(rank) != expected or expected > 1_000_000:
                raise ValueError("unexpected rank sequence")
            domain = psl.psl_registrable_domain(ctx, name.encode("idna"))
            if domain and domain not in seen:
                seen.add(domain)
                strata[(expected - 1) // 100_000].append((expected, domain.decode()))
    psl.psl_free.argtypes = [ctypes.c_void_p]
    psl.psl_free(ctx)
    if expected != 1_000_000:
        raise ValueError("incomplete ranking")
    rng = random.Random(args.seed)
    samples = [rng.sample(group, 10_000) for group in strata]
    # Every contiguous block of ten includes one site per rank stratum.
    rows = [row for group in zip(*samples) for row in group]
    with args.manifest.open("x") as out:
        for rank, domain in rows:
            out.write(f"{rank},{domain}\n")
    args.manifest.with_suffix(".meta.json").write_text(
        json.dumps(
            {
                "list_id": args.list_id,
                "ranking_sha256": digest(args.ranks),
                "psl_sha256": digest(args.psl),
                "seed": args.seed,
                "manifest_sha256": digest(args.manifest),
                "sites": len(rows),
            },
            indent=2,
        )
    )


def database(folder):
    db = sqlite3.connect(folder / "measurements.sqlite")
    db.executescript("""
        pragma journal_mode=WAL;
        create table if not exists runs(rank integer, version text, mode text, row text,
            primary key(rank,version,mode));
        create table if not exists active(rank integer, version text, mode text,
            primary key(rank,version,mode));
        create table if not exists interruptions(at real, count integer);
        create table if not exists blocked(url text primary key);
        create table if not exists origins(origin text primary key, last integer, until integer);
    """)
    return db


async def budget(reader, writer, db):
    try:
        op, key, ms = json.loads(await reader.readline())
        now = time.time_ns() // 1_000_000
        answer = 0
        if op == "deny":
            db.execute("insert or ignore into blocked values(?)", (key,))
        elif op == "denied":
            answer = int(
                bool(db.execute("select 1 from blocked where url=?", (key,)).fetchone())
            )
        elif op in ("slot", "defer"):
            # Serialize read/modify/write when separate ECS comparison tasks share a journal.
            db.execute("begin immediate")
            last, until = db.execute(
                "select last,until from origins where origin=?", (key,)
            ).fetchone() or (0, 0)
            ms = min(ms, 2**62)
            if op == "defer":
                until = max(until, now + ms)
            else:
                answer = max(0, until - now, last + ms - now)
                if answer == 0:
                    last, until = now, now + ms
            if not answer:
                db.execute(
                    "insert or replace into origins values(?,?,?)", (key, last, until)
                )
        else:
            raise ValueError(op)
        db.commit()
        writer.write(f"{answer}\n".encode())
        await writer.drain()
    except Exception:
        db.rollback()
        raise
    finally:
        writer.close()


class Worker:
    async def start(self, binary, socket, log):
        self.pending = {}
        env = os.environ.copy()
        env.pop("CRAWL4RS_DOCUMENT_PARSER_URL", None)
        self.proc = await asyncio.create_subprocess_exec(
            str(binary.resolve()),
            socket,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=log,
            env=env,
        )
        if await asyncio.wait_for(self.proc.stdout.readline(), 60) != b"ready\n":
            raise RuntimeError(f"{binary} startup failed, see worker log")
        self.reader = asyncio.create_task(self.read())

    async def read(self):
        try:
            async for line in self.proc.stdout:
                row = json.loads(line)
                future = self.pending.pop(row["id"])
                if not future.done():
                    future.set_result(row)
        finally:
            for fut in self.pending.values():
                if not fut.done():
                    fut.set_exception(RuntimeError("worker terminated"))

    async def fetch(self, key, url, mode):
        future = asyncio.get_running_loop().create_future()
        self.pending[key] = future
        self.proc.stdin.write(
            (json.dumps({"id": key, "url": url, "mode": mode}) + "\n").encode()
        )
        await self.proc.stdin.drain()
        return await asyncio.wait_for(future, 75)


def category(row):
    err = row["error"].lower()
    code = (row.get("execution") or {}).get("error_code")
    if "paired robots protection" in err:
        return "paired_protection"
    if code == "robots_denied" or err.startswith("robots.txt denied "):
        return "robots_denied"
    if row["ok"] and row["markdown_bytes"]:
        return "success"
    if row["ok"] and row.get("saving") in ("reference", "immediate"):
        return "empty_restricted_delivery"
    if "access-restriction cooldown" in err or "access restriction cooldown" in err:
        return "access_restriction"
    if code == "access_restricted" or "challenge" in err or "access denied" in err:
        return "access_restriction"
    if code == "robots_unavailable" or "robots.txt unavailable" in err:
        return "robots_unavailable"
    for needle, label in [
        ("dns", "dns"),
        ("tls", "tls"),
        ("certificate", "tls"),
        ("deadline", "timeout"),
        ("timed out", "timeout"),
        ("connect", "connection"),
        ("browser", "browser"),
    ]:
        if needle in err:
            return label
    if row["status"] == 429:
        return "rate_limit"
    if row["status"] and row["status"] >= 400:
        return "http_error"
    return code or (row.get("execution") or {}).get("error_stage") or "empty_markdown"


async def run(args):
    folder = args.folder
    folder.mkdir(parents=True, exist_ok=True)
    with ExitStack() as resources:
        await run_locked(args, resources)


async def run_locked(args, resources):
    folder = args.folder
    lock = resources.enter_context((folder / "run.lock").open("a"))
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    bins = {"baseline": args.baseline, "candidate": args.candidate}
    provenance = {
        "manifest": digest(args.manifest),
        "runner": digest(Path(__file__)),
        "binaries": {k: digest(v) for k, v in bins.items()},
        "concurrency": args.jobs,
    }
    # ECS launchers use the bundled dynamic loader. Compare the executable
    # payloads as well as the scripts so distinct names cannot mask identical code.
    payloads = {}
    for label, binary in bins.items():
        companion = binary.with_name(binary.name + ".elf")
        payloads[label] = digest(companion) if companion.is_file() else provenance["binaries"][label]
    if len(set(payloads.values())) != 2:
        raise ValueError("identical worker executable payloads")
    if payloads != provenance["binaries"]:
        provenance["executable_payloads"] = payloads
    policy_folder = getattr(args, "policy_folder", None)
    if policy_folder is not None:
        if not (policy_folder / "measurements.sqlite").is_file():
            raise ValueError("shared policy journal is missing")
        provenance["policy_folder"] = str(policy_folder.resolve())
    if len(set(provenance["binaries"].values())) != 2:
        raise ValueError("identical worker binaries")
    stamp = folder / "provenance.json"
    if stamp.exists() and json.loads(stamp.read_text()) != provenance:
        raise ValueError("measurement inputs changed; use a fresh directory")
    stamp.write_text(json.dumps(provenance, indent=2))
    db = resources.enter_context(closing(database(folder)))
    policy_db = resources.enter_context(closing(database(policy_folder))) if policy_folder else db
    interrupted = db.execute("select count(*) from active").fetchone()[0]
    if interrupted:
        db.execute("insert into interruptions values(?,?)", (time.time(), interrupted))
        db.execute("delete from active")
        db.commit()
    with args.manifest.open() as file:
        sites = iter(list(csv.reader(file))[: args.limit])
    with (
        tempfile.TemporaryDirectory() as tmp,
        (folder / "worker.log").open("ab") as log,
    ):
        socket = tmp + "/budget.sock"
        server = await asyncio.start_unix_server(lambda r, w: budget(r, w, policy_db), socket)
        workers = {}

        async def monitor():
            while True:
                # Host network totals include other processes and exclude loopback.
                net = [
                    line.split(":")[1].split()
                    for line in Path("/proc/net/dev").read_text().splitlines()[2:]
                    if line.split(":")[0].strip() != "lo"
                ]
                stats = {
                    "at": time.time(),
                    "cells": db.execute("select count(*) from runs").fetchone()[0],
                    "db_bytes": sum(
                        p.stat().st_size for p in folder.glob("measurements.sqlite*")
                    ),
                    "host_rx_bytes": sum(int(row[0]) for row in net),
                    "host_tx_bytes": sum(int(row[8]) for row in net),
                }
                chrome_kib = 0
                for proc in Path("/proc").glob("[0-9]*/status"):
                    try:
                        status = dict(
                            line.split(":", 1)
                            for line in proc.read_text().splitlines()
                            if ":" in line
                        )
                        if status.get("Name", "").strip() in ("chrome", "chromium"):
                            chrome_kib += int(status.get("VmRSS", "0").split()[0])
                    except (OSError, ValueError):
                        continue
                stats["host_chrome_rss_sum_kib"] = chrome_kib
                with (folder / "resources.jsonl").open("a") as out:
                    out.write(json.dumps(stats) + "\n")
                await asyncio.sleep(60)

        meter = asyncio.create_task(monitor())
        try:
            for version, binary in bins.items():
                worker = Worker()
                workers[version] = worker
                await worker.start(binary, socket, log)

            async def lane():
                for rank, domain in sites:
                    order = [(v, m) for v in bins for m in ("http", "auto")]
                    random.Random(int(rank)).shuffle(order)
                    for version, mode in order:
                        key = (int(rank), version, mode)
                        if db.execute(
                            "select 1 from runs where rank=? and version=? and mode=?",
                            key,
                        ).fetchone():
                            continue
                        db.execute("insert into active values(?,?,?)", key)
                        db.commit()
                        row = await workers[version].fetch(
                            f"{rank}/{version}/{mode}", "https://" + domain + "/", mode
                        )
                        row["category"] = category(row)
                        db.execute(
                            "insert into runs values(?,?,?,?)", (*key, json.dumps(row))
                        )
                        db.execute(
                            "delete from active where rank=? and version=? and mode=?",
                            key,
                        )
                        db.commit()

            await asyncio.gather(*(lane() for _ in range(args.jobs)))
        finally:
            meter.cancel()
            server.close()
            await server.wait_closed()
            for worker in workers.values():
                if hasattr(worker, "proc") and worker.proc.returncode is None:
                    worker.proc.stdin.close()
                    try:
                        await asyncio.wait_for(worker.proc.wait(), 5)
                    except TimeoutError:
                        worker.proc.kill()
                        await worker.proc.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="cmd", required=True)
    p = sub.add_parser("freeze")
    p.add_argument("ranks", type=Path)
    p.add_argument("list_id")
    p.add_argument("psl", type=Path)
    p.add_argument("manifest", type=Path)
    p.add_argument("--seed", type=int, default=20261121)
    for cmd in ("run", "summary"):
        p = sub.add_parser(cmd)
        p.add_argument("manifest", type=Path)
        p.add_argument("folder", type=Path)
        if cmd == "run":
            p.add_argument("baseline", type=Path)
            p.add_argument("candidate", type=Path)
            p.add_argument("--policy-folder", type=Path, help="share publisher pacing and confirmed refusals with another local benchmark")
            p.add_argument("--jobs", type=int, choices=range(1, 17), default=16)
            p.add_argument(
                "--limit",
                type=int,
                choices=range(1, 100001),
                default=100000,
                metavar="SITES",
            )
    args = parser.parse_args()
    if args.cmd == "freeze":
        freeze(args)
    elif args.cmd == "run":
        asyncio.run(run(args))
    else:
        from live_report import analyze

        print(json.dumps(analyze(args.manifest, args.folder), indent=2))


if __name__ == "__main__":
    main()
