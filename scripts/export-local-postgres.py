#!/usr/bin/env python3
"""Print a one-time PostgreSQL import transaction from read-only legacy snapshots."""
import argparse
from pathlib import Path
import sqlite3
import sys


TABLES = (
    ("crawls", ("id", "tenant", "status", "idempotency_key", "webhook_url",
                "webhook_result", "payload_json", "created_at", "remaining",
                "enqueued", "page_limit")),
    ("pages", ("crawl_id", "seq", "body_json")),
    ("page_items", ("crawl_id", "item_id", "seq")),
    ("events", ("crawl_id", "seq", "body_json")),
    ("seen", ("crawl_id", "url")),
    ("finished", ("crawl_id", "item_id")),
    ("usage", ("tenant", "day", "pages", "browser_pages", "artifact_bytes", "llm_calls")),
)
DEFAULT_CRAWL_COLUMNS = {"webhook_result": "NULL", "remaining": "0", "enqueued": "0", "page_limit": "0"}


def copy_value(value):
    if value is None:
        return r"\N"
    if isinstance(value, bytes) or "\0" in str(value):
        raise ValueError("legacy field cannot be represented as PostgreSQL text")
    return (str(value).replace("\\", r"\\").replace("\t", r"\t")
            .replace("\n", r"\n").replace("\r", r"\r"))


def export(jobs, usage, output):
    tables = ", ".join(table for table, _ in TABLES)
    existing = " OR ".join(f"EXISTS (SELECT FROM {table})" for table, _ in TABLES)
    schema = Path(__file__).resolve().parents[1] / "crates/control/src"
    print(r"\set ON_ERROR_STOP on", "BEGIN;", file=output, sep="\n")
    print("SET LOCAL lock_timeout = '5s';", file=output)
    for name in ("postgres_jobs.sql", "postgres_usage.sql"):
        print((schema / name).read_text(), file=output)
    print(f"LOCK TABLE {tables} IN ACCESS EXCLUSIVE MODE;", file=output)
    print(f"DO $$ BEGIN IF {existing} THEN", file=output)
    print("RAISE EXCEPTION 'target tables must be empty'; END IF; END $$;", file=output)
    counts = {}
    for table, columns in TABLES:
        source = usage if table == "usage" else jobs
        available = {column[1] for column in source.execute(f"PRAGMA table_info({table})")}
        if table == "page_items" and not available:
            # This index was introduced after the earliest local job schema.
            counts[table] = 0
            continue
        fallback = DEFAULT_CRAWL_COLUMNS if table == "crawls" else {}
        missing = set(columns) - available - fallback.keys()
        if missing:
            raise ValueError(f"missing legacy columns in {table}: {', '.join(sorted(missing))}")
        selection = ", ".join(column if column in available else fallback[column] for column in columns)
        print(f"COPY {table} ({', '.join(columns)}) FROM STDIN;", file=output)
        count = 0
        for count, row in enumerate(source.execute(f"SELECT {selection} FROM {table}"), 1):
            print("\t".join(map(copy_value, row)), file=output)
        print(r"\.", file=output)
        counts[table] = count
    print("DO $$ DECLARE actual bigint; BEGIN", file=output)
    for table, expected in counts.items():
        print(f"SELECT count(*) INTO actual FROM {table};", file=output)
        print(f"IF actual <> {expected} THEN", file=output)
        print(f"RAISE EXCEPTION 'row count mismatch for {table}: expected {expected}, got %', actual;", file=output)
        print("END IF;", file=output)
    print("END $$;", file=output)
    print("COMMIT;", file=output)
    report = ", ".join(f"'{table}', {count}" for table, count in counts.items())
    print(f"SELECT json_build_object({report}) AS imported_row_counts;", file=output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("legacy_jobs", type=Path)
    parser.add_argument("legacy_usage", type=Path)
    args = parser.parse_args()
    connections = []
    try:
        for source in (args.legacy_jobs, args.legacy_usage):
            snapshot = source.resolve(strict=True)
            wal = snapshot.with_name(snapshot.name + "-wal")
            if wal.exists() and wal.stat().st_size:
                raise ValueError(f"{snapshot.name} has a nonempty WAL; use a checkpointed backup")
            connection = sqlite3.connect(snapshot.as_uri() + "?mode=ro&immutable=1", uri=True)
            connections.append(connection)
            connection.execute("BEGIN")
            if connection.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise ValueError(f"{snapshot.name} failed SQLite integrity verification")
        export(*connections, sys.stdout)
    except (OSError, ValueError, sqlite3.Error) as error:
        parser.exit(1, f"Legacy export aborted: {error}\n")
    finally:
        for connection in connections:
            connection.close()


if __name__ == "__main__":
    main()
