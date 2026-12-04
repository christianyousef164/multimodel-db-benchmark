"""Read-only follow-up: PostgreSQL Q5 plans and SurrealDB W2 target selection.
Run in the existing project root. No inserts, updates, deletes or index changes.
"""

import argparse
import json
import os
from pathlib import Path

import psycopg
from surrealdb import RecordID, Surreal

import benchmark as b


def postgres_plans():
    with psycopg.connect(
        host="127.0.0.1",
        port=5433,
        dbname="multimodel",
        user="benchmark",
        password=os.environ["POSTGRES_PASSWORD"],
        autocommit=True,
    ) as db:
        db.execute("SET default_transaction_read_only = on")
        for size in (100000, 1000000):
            db.execute(f"SET search_path TO gdelt_{size}")
            print(f"\n=== PostgreSQL Q5 | {size:,} events ===", flush=True)
            for row in db.execute(
                "EXPLAIN (ANALYZE, BUFFERS, SETTINGS) " + b.SQL["Q5"]
            ).fetchall():
                print(row[0], flush=True)


def surreal_plans(meta):
    with Surreal("ws://127.0.0.1:8001") as db:
        db.signin(
            {
                "username": os.environ["SURREAL_USER"],
                "password": os.environ["SURREAL_PASS"],
            }
        )
        for size in (1000, 1000000):
            db.use("gdelt", f"gdelt_{size}")
            original = meta["update_originals"][str(size)]
            ids = [RecordID("events", row["event_id"]) for row in original]
            b.require(len(ids) == 100, "Expected 100 update IDs")
            print(
                f"\n=== SurrealDB W2 read-only target-selection diagnostic | {size:,} events ===",
                flush=True,
            )
            expected = b.event_contents(original)
            for label, query in [
                ("Original WHERE predicate", "SELECT * FROM events WHERE id IN $ids;"),
                ("Direct ID lookup", "SELECT * FROM $ids;"),
            ]:
                print(f"\n{label}", flush=True)
                rows = db.query(query, {"ids": ids}).first()
                b.require(
                    b.event_contents(rows) == expected,
                    "Read-only selection differs from original baseline",
                )
                print("All 100 records match original data.", flush=True)
                print(
                    db.query("EXPLAIN ANALYZE " + query, {"ids": ids}).first(),
                    flush=True,
                )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("metadata", type=Path)
    args = p.parse_args()
    meta = json.loads(args.metadata.read_text(encoding="utf-8"))
    b.require(
        meta["kind"] == "formal" and meta["status"] == "passed",
        "Expected completed formal run metadata",
    )
    b.require(
        b.digest(Path("benchmark.py")) == meta["source_sha256"]["benchmark.py"],
        "Benchmark source differs from measured revision",
    )
    b.load_dotenv(".env")
    services = set(b.cmd("docker", "compose", "ps", "-a", "--services").splitlines())
    b.require(set(b.ENGINES) <= services, "Missing container; not creating one")
    initial = b.running().intersection(b.ENGINES)
    try:
        for engine, action in [
            ("postgres", postgres_plans),
            ("surrealdb", lambda: surreal_plans(meta)),
        ]:
            b.compose("stop", *b.ENGINES)
            b.compose("start", "--wait", engine)
            action()
    finally:
        b.compose("stop", *b.ENGINES)
        if initial:
            b.compose("start", "--wait", *(e for e in b.ENGINES if e in initial))
    print("\nDIAGNOSTICS COMPLETE — no database records modified.", flush=True)


if __name__ == "__main__":
    main()
