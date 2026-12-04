"""Run the existing GDELT workload; start with the 1K pilot.
No database creation, reloads, or index changes. Run from the project root.
"""

import argparse
import csv
import hashlib
import json
import os
import platform
import subprocess
import sys
from collections import Counter, defaultdict, deque
from contextlib import contextmanager
from datetime import UTC, date, datetime
from importlib.metadata import version
from pathlib import Path
from statistics import mean, stdev
from time import perf_counter
from uuid import uuid4

import psycopg
from arango import ArangoClient
from dotenv import load_dotenv
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from surrealdb import RecordID, Surreal

from load_scaled_data import FIELDS, arango_record, read_records, surreal_record
from prepare_scaled_data import event_record, raw_rows

ENGINES = ("postgres", "arangodb", "surrealdb")
SIZES = (1000, 10000, 100000, 1000000)
DIRECT = 1332291273
GRAPH = 1332291601
OPS = ("Q1", "Q2", "Q3", "Q4", "Q5", "Q6", "W1", "W2")
RUNS = 6
ROOT = Path("data/processed")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def cmd(*args):
    return subprocess.check_output(args, text=True).strip()


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True)


def running():
    return set(
        cmd("docker", "compose", "ps", "--status", "running", "--services").splitlines()
    )


def digest(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def reference(size):
    """Independent answers from JSONL, not from any DBMS."""
    folder = ROOT / str(size)
    q1, q2, updates, us = [], [], [], set()
    groups = Counter()
    for e in read_records(folder, "events"):
        if len(updates) < 100:
            updates.append(e)
        i = e["event_id"]
        groups[e["event_root_code"]] += 1
        if i == DIRECT:
            q1.append({k: e[k] for k in ("event_id", "event_code")})
        if e["country_code"] == "US":
            us.add(i)
            if (
                e["event_root_code"] == "04"
                and "2026-01-01" <= e["event_date"] < "2027-01-01"
            ):
                q2.append(i)
    articles, sources = set(), defaultdict(set)
    for m in read_records(folder, "mentions"):
        if m["event_id"] == GRAPH:
            articles.add(m["article_id"])
            sources[m["source"]].add(m["article_id"])
    urls = {
        a["url"]
        for a in read_records(folder, "articles")
        if a["article_id"] in articles
    }
    related = set()
    for m in read_records(folder, "mentions"):
        i = m["event_id"]
        if m["article_id"] in articles and i != GRAPH and i in us:
            related.add(i)
    require(
        len(q1) == 1 and len(updates) == 100 and q2 and urls and related and sources,
        "Unexpected empty workload or missing events",
    )
    require(
        all(e["review_status"] == "unreviewed" for e in updates),
        "Unexpected source status",
    )
    return {
        "Q1": q1,
        "Q2": sorted(q2),
        "Q3": sorted(groups.items()),
        "Q4": sorted(urls),
        "Q5": sorted(related),
        "Q6": sorted((s, len(a)) for s, a in sources.items()),
    }, updates


def reserved_events():
    """Same last 100 real source events as the earlier write test."""
    tail = deque(maxlen=100)
    for _, _, row in raw_rows(Path("data/raw/gdelt2"), "export"):
        tail.append(row)
    rows = [event_record(r) for r in tail]
    ids = {r["event_id"] for r in rows}
    require(len(ids) == 100, "Reserved IDs must be unique")
    require(
        not any(r["event_id"] in ids for r in read_records(ROOT / "1000000", "events")),
        "Reserved IDs overlap the largest prepared dataset",
    )
    return rows


# Same logical workload; native SQL, AQL and SurrealQL.
SQL = {
    "Q1": f"SELECT event_id,event_code FROM events WHERE event_id={DIRECT}",
    "Q2": """SELECT event_id FROM events WHERE country_code='US'
        AND event_root_code='04' AND event_date >= '2026-01-01'
        AND event_date < '2027-01-01' ORDER BY event_id""",
    "Q3": "SELECT event_root_code, COUNT(*) AS total FROM events GROUP BY event_root_code ORDER BY event_root_code",
    "Q4": f"""SELECT DISTINCT a.url FROM articles a JOIN mentions m
        ON a.article_id=m.article_id WHERE m.event_id={GRAPH}""",
    "Q5": f"""SELECT DISTINCT e.event_id FROM mentions m1 JOIN mentions m2
        ON m1.article_id=m2.article_id JOIN events e ON e.event_id=m2.event_id
        WHERE m1.event_id={GRAPH} AND e.event_id<>{GRAPH} AND e.country_code='US' """,
    "Q6": f"""SELECT source, COUNT(DISTINCT article_id) AS total FROM mentions
        WHERE event_id={GRAPH} GROUP BY source ORDER BY total DESC, source ASC""",
}
AQL = {
    "Q1": f'''FOR e IN events FILTER e._key == "{DIRECT}"
        RETURN {{event_id:e.event_id,event_code:e.event_code}}''',
    "Q2": """FOR e IN events FILTER e.country_code == "US"
        FILTER e.event_root_code == "04" FILTER e.event_date >= "2026-01-01"
        FILTER e.event_date < "2027-01-01" SORT e.event_id RETURN {event_id:e.event_id}""",
    "Q3": """FOR e IN events COLLECT category=e.event_root_code WITH COUNT INTO total
        SORT category RETURN {event_root_code:category,total:total}""",
    "Q4": f'FOR a IN 1..1 INBOUND "events/{GRAPH}" mentions RETURN DISTINCT a.url',
    "Q5": f"""FOR a IN 1..1 INBOUND "events/{GRAPH}" mentions
        FOR e IN 1..1 OUTBOUND a._id mentions FILTER e.event_id != {GRAPH}
        FILTER e.country_code == "US" RETURN DISTINCT e.event_id""",
    "Q6": f"""FOR m IN mentions FILTER m._to == "events/{GRAPH}"
        COLLECT source=m.source INTO ids=m.article_id LET total=LENGTH(UNIQUE(ids))
        SORT total DESC, source ASC RETURN {{source:source,total:total}}""",
}
SURREAL = {
    "Q1": f"SELECT event_id,event_code FROM events:{DIRECT};",
    "Q2": SQL["Q2"] + ";",
    "Q3": "SELECT event_root_code,count() AS total FROM events GROUP BY event_root_code ORDER BY event_root_code;",
    "Q4": f"SELECT VALUE array::group(<-mentions<-articles.url) FROM ONLY events:{GRAPH};",
    "Q5": """SELECT VALUE event_id FROM array::group($start<-mentions<-articles->mentions->events)
        WHERE country_code=$country AND event_id != $event;""",
    "Q6": """SELECT source,count() AS total FROM (SELECT source,article_id FROM mentions
        WHERE out=$start GROUP BY source,article_id) GROUP BY source ORDER BY total DESC,source ASC;""",
}


def normalize_answer(op, rows):
    if op == "Q1":
        return rows
    if op in ("Q2", "Q5"):
        values = [r["event_id"] if isinstance(r, dict) else r for r in rows]
        return values if op == "Q2" else sorted(values)
    if op == "Q3":
        return [(r["event_root_code"], r["total"]) for r in rows]
    if op == "Q4":
        return sorted(r["url"] if isinstance(r, dict) else r for r in rows)
    if op == "Q6":
        require(
            all(a["total"] >= b["total"] for a, b in zip(rows, rows[1:])),
            "Q6 ranking is not descending",
        )
        # Ties are compared by source identity, independently of DB collation.
        return sorted((r["source"], r["total"]) for r in rows)
    raise ValueError(op)


def event_contents(rows):
    def normal(v):
        if isinstance(v, datetime):
            return v.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        return v.isoformat() if isinstance(v, date) else v

    result = {}
    for r in rows:
        i = r["event_id"]
        require(i not in result, "Duplicate event ID in write verification")
        result[i] = {k: normal(r.get(k)) for k in FIELDS["events"]}
    return result


@contextmanager
def connect(engine, size):
    """Yield native operations with one persistent connection per dataset."""
    name = f"gdelt_{size}"
    if engine == "postgres":
        with psycopg.connect(
            host="127.0.0.1",
            port=5433,
            dbname="multimodel",
            user="benchmark",
            password=os.environ["POSTGRES_PASSWORD"],
            autocommit=True,
            row_factory=dict_row,
        ) as db:
            db.execute(f"SET search_path TO {name}")
            settings = {
                r["name"]: r["setting"]
                for r in db.execute("""SELECT name,setting FROM pg_settings WHERE name IN
                ('server_version','fsync','synchronous_commit','full_page_writes','shared_buffers','work_mem','max_parallel_workers_per_gather')""").fetchall()
            }
            require(settings["fsync"] == "on", "PostgreSQL fsync must be on")
            db.execute("SET synchronous_commit = on")
            settings["benchmark_synchronous_commit"] = "on"
            yield (
                lambda q: db.execute(SQL[q]).fetchall(),
                lambda ids: db.execute(
                    "SELECT * FROM events WHERE event_id=ANY(%s)", (ids,)
                ).fetchall(),
                lambda rows: db.execute(
                    "INSERT INTO events SELECT * FROM jsonb_populate_recordset(NULL::events,%s)",
                    (Jsonb(rows),),
                ),
                lambda ids, s: db.execute(
                    "UPDATE events SET review_status=%s WHERE event_id=ANY(%s)",
                    (s, ids),
                ),
                lambda ids: db.execute(
                    "DELETE FROM events WHERE event_id=ANY(%s)", (ids,)
                ),
                settings,
            )
    elif engine == "arangodb":
        client = ArangoClient(hosts="http://127.0.0.1:8529")
        try:
            db = client.db(
                name, username="root", password=os.environ["ARANGO_ROOT_PASSWORD"]
            )

            def run(q, **params):
                return list(db.aql.execute(q, bind_vars=params, cache=False))

            yield (
                lambda q: run(AQL[q]),
                lambda ids: run(
                    "FOR e IN events FILTER e._key IN @keys RETURN e",
                    keys=[str(i) for i in ids],
                ),
                lambda rows: run(
                    "FOR e IN @rows INSERT e INTO events OPTIONS {waitForSync:true}",
                    rows=[arango_record("events", r) for r in rows],
                ),
                lambda ids, s: run(
                    "FOR k IN @keys UPDATE k WITH {review_status:@status} IN events OPTIONS {waitForSync:true}",
                    keys=[str(i) for i in ids],
                    status=s,
                ),
                lambda ids: run(
                    "FOR k IN @keys REMOVE k IN events OPTIONS {waitForSync:true}",
                    keys=[str(i) for i in ids],
                ),
                {
                    "server_version": db.version(),
                    "query_result_cache": False,
                    "waitForSync": True,
                },
            )
        finally:
            client.close()
    else:
        info = json.loads(cmd("docker", "inspect", "multimodel-surrealdb"))[0]["Config"]
        env = dict(s.split("=", 1) for s in info["Env"] if "=" in s)
        paths = [s for s in info["Cmd"] if s.startswith("surrealkv:")]
        require(
            len(paths) == 1 and "?" not in paths[0],
            "Inspect SurrealKV path sync parameters before running",
        )
        sync = env.get(
            "SURREAL_DATASTORE_SYNC", env.get("SURREAL_DATASTORE_SYNC_DATA", "every")
        )
        require(
            sync == "every",
            "SurrealKV synchronization is not every commit; stop before writes",
        )
        settings = {
            "server_version": cmd(
                "docker", "exec", "multimodel-surrealdb", "/surreal", "version"
            ),
            "storage_path": paths[0],
            "sync": sync,
            "sync_source": "environment"
            if ("SURREAL_DATASTORE_SYNC" in env or "SURREAL_DATASTORE_SYNC_DATA" in env)
            else "documented SurrealKV default",
        }
        require(
            "4.0.1" in settings["server_version"],
            "Unexpected SurrealDB version; review sync policy",
        )
        with Surreal("ws://127.0.0.1:8001") as db:
            db.signin(
                {
                    "username": os.environ["SURREAL_USER"],
                    "password": os.environ["SURREAL_PASS"],
                }
            )
            db.use("gdelt", name)

            def run(q, **params):
                return db.query(q, params).first()

            def read(q):
                if q == "Q5":
                    return run(
                        SURREAL[q],
                        start=RecordID("events", GRAPH),
                        country="US",
                        event=GRAPH,
                    )
                if q == "Q6":
                    return run(SURREAL[q], start=RecordID("events", GRAPH))
                return run(SURREAL[q])

            def ids(values):
                return [RecordID("events", i) for i in values]

            yield (
                read,
                lambda keys: run(
                    "SELECT * FROM events WHERE id IN $ids;", ids=ids(keys)
                ),
                lambda rows: run(
                    "INSERT INTO events $rows RETURN NONE;",
                    rows=[surreal_record("events", r) for r in rows],
                ),
                lambda keys, s: run(
                    "UPDATE events SET review_status=$status WHERE id IN $ids RETURN NONE;",
                    ids=ids(keys),
                    status=s,
                ),
                lambda keys: run(
                    "DELETE events WHERE id IN $ids RETURN NONE;", ids=ids(keys)
                ),
                settings,
            )


def test_workload(engine, size, expected, updates, reserved, record, metadata):
    update_ids = [r["event_id"] for r in updates]
    reserve_ids = [r["event_id"] for r in reserved]
    original = event_contents(updates)
    changed = event_contents([dict(r, review_status="reviewed") for r in updates])
    inserted = event_contents(reserved)
    with connect(engine, size) as (read, fetch, insert, update, delete, settings):
        metadata["settings"][engine] = settings
        print(engine, "settings:", settings, flush=True)
        require(
            event_contents(fetch(update_ids)) == original, "Update baseline mismatch"
        )
        require(
            not fetch(reserve_ids), "Reserved events already present; no changes made"
        )
        for op in OPS:
            elapsed = []
            for run in range(1, RUNS + 1):
                t = None
                try:
                    if op.startswith("Q"):
                        start = perf_counter()
                        result = read(op)
                        t = (perf_counter() - start) * 1000
                        require(
                            normalize_answer(op, result) == expected[op],
                            f"{op}: answer mismatch",
                        )
                        count = len(expected[op])
                    elif op == "W1":
                        require(
                            not fetch(reserve_ids), "Reserved events already present"
                        )
                        start = perf_counter()
                        insert(reserved)
                        t = (perf_counter() - start) * 1000
                        require(
                            event_contents(fetch(reserve_ids)) == inserted,
                            "Insert verification failed",
                        )
                        delete(reserve_ids)
                        require(not fetch(reserve_ids), "Insert cleanup failed")
                        count = 100
                    else:
                        require(
                            event_contents(fetch(update_ids)) == original,
                            "Update baseline mismatch",
                        )
                        start = perf_counter()
                        update(update_ids, "reviewed")
                        t = (perf_counter() - start) * 1000
                        require(
                            event_contents(fetch(update_ids)) == changed,
                            "Update verification failed",
                        )
                        update(update_ids, "unreviewed")
                        require(
                            event_contents(fetch(update_ids)) == original,
                            "Update cleanup failed",
                        )
                        count = 100
                    record(engine, size, op, run, t, count, "pass")
                except BaseException:
                    record(engine, size, op, run, t, None, "failed")
                    print(
                        f"STOP: {engine}/{size}/{op}/run {run}. If a write was attempted, inspect its exact IDs in metadata.json before any retry.",
                        file=sys.stderr,
                        flush=True,
                    )
                    raise
                if run > 1:
                    elapsed.append(t)
            print(
                f"{engine:10} {size:>8,} {op}: {mean(elapsed):.3f} ms (SD {stdev(elapsed):.3f}) | {count} results/affected | PASS",
                flush=True,
            )
        require(
            not fetch(reserve_ids) and event_contents(fetch(update_ids)) == original,
            "Final write baseline mismatch",
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--size", type=int, choices=SIZES, default=1000)
    parser.add_argument("--engine", choices=(*ENGINES, "all"), default="all")
    args = parser.parse_args()
    load_dotenv(".env")
    services = set(cmd("docker", "compose", "ps", "-a", "--services").splitlines())
    require(set(ENGINES) <= services, "Missing container; no container will be created")
    expected, updates = reference(args.size)
    reserved = reserved_events()
    initial = running()
    tag = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    folder = Path("results") / ("pilot_" + tag)
    folder.mkdir(parents=True, exist_ok=False)
    meta = {
        "kind": "pilot_not_formal",
        "size": args.size,
        "engines": args.engine,
        "runs": RUNS,
        "warmup": 1,
        "git_commit": cmd("git", "rev-parse", "HEAD"),
        "git_status": cmd("git", "status", "--short"),
        "script_sha256": digest(Path(__file__)),
        "platform": platform.platform(),
        "cpu_count": os.cpu_count(),
        "hardware": cmd("lscpu"),
        "memory": cmd("free", "-h"),
        "disk": cmd("df", "-h", "/mnt/c", "/mnt/d"),
        "drivers": {p: version(p) for p in ("psycopg", "python-arango", "surrealdb")},
        "dataset_sha256": {
            t: digest(ROOT / str(args.size) / f"{t}.jsonl")
            for t in ("events", "articles", "mentions")
        },
        "direct_event": DIRECT,
        "graph_event": GRAPH,
        "filter": ["US", "04", "2026-01-01", "2027-01-01"],
        "expected_read_counts": {k: len(v) for k, v in expected.items()},
        "reserved_events": reserved,
        "update_originals": updates,
        "settings": {},
        "resources": {},
        "status": "running",
    }

    def save():
        (folder / "metadata.json").write_text(
            json.dumps(meta, indent=2) + "\n", encoding="utf-8"
        )

    save()
    print("Pilot output:", folder, flush=True)
    print("Expected read counts:", meta["expected_read_counts"], flush=True)
    success = False
    try:
        with (folder / "raw.csv").open("x", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(
                [
                    "engine",
                    "size",
                    "operation",
                    "run",
                    "warmup",
                    "elapsed_ms",
                    "result_count",
                    "status",
                ]
            )

            def record(engine, size, op, run, t, count, status):
                writer.writerow([engine, size, op, run, run == 1, t, count, status])
                f.flush()
                save()

            for engine in ENGINES if args.engine == "all" else (args.engine,):
                compose("stop", *ENGINES)
                compose("start", "--wait", engine)
                require(
                    running().intersection(ENGINES) == {engine},
                    "Project isolation failed",
                )
                host = json.loads(cmd("docker", "inspect", f"multimodel-{engine}"))[0][
                    "HostConfig"
                ]
                meta["resources"][engine] = {
                    k: host.get(k)
                    for k in (
                        "Memory",
                        "MemorySwap",
                        "NanoCpus",
                        "CpuQuota",
                        "CpuPeriod",
                        "CpusetCpus",
                    )
                }
                test_workload(
                    engine, args.size, expected, updates, reserved, record, meta
                )
            success = True
            meta["status"] = "passed"
    finally:
        if not success:
            meta["status"] = "failed_inspect_before_retry"
        save()
        if success:
            compose("stop", *ENGINES)
            if initial:
                compose("start", "--wait", *[e for e in ENGINES if e in initial])
    print("PILOT PASSED:", folder, flush=True)


if __name__ == "__main__":
    main()
