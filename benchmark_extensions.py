"""Read-only GDELT supplementary experiments A (fan-out) and B (composition).
Run in the existing project root. No reloads, writes, index changes or installs.
A freezes case selection before timing; B reuses the same cases and reference answers.
"""

import argparse
import csv
import hashlib
import json
import math
import os
import random
import subprocess
from array import array
from collections import Counter, defaultdict
from contextlib import contextmanager
from datetime import UTC, datetime
from importlib.metadata import version
from pathlib import Path
from statistics import mean, median, stdev
from time import perf_counter
from uuid import uuid4
from zipfile import ZIP_DEFLATED, ZipFile

ENGINES = ("postgres", "arangodb", "surrealdb")
SIZE = 1_000_000
ROOT = Path("data/processed") / str(SIZE)
TABLES = ("events", "articles", "mentions")
COUNTS = (1_000_000, 409_663, 2_592_390)
RUNS = 6
SEED = 415
BANDS = ("low", "medium", "high")
DRIVERS = ("psycopg", "python-arango", "surrealdb")
RES_KEYS = ("Memory", "MemorySwap", "NanoCpus", "CpuQuota", "CpuPeriod", "CpusetCpus")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def cmd(*args):
    return subprocess.check_output(args, text=True).strip()


def compose(*args):
    subprocess.run(["docker", "compose", *args], check=True)


def digest(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()


def records(folder, table):
    with (folder / f"{table}.jsonl").open(encoding="utf-8") as f:
        for line in f:
            yield json.loads(line)


def save_json(path, value):
    Path(path).write_text(
        json.dumps(value, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )


def degree_bands(hist):
    """Use inclusive median and 99th-percentile boundaries; keep ties intact.
    If necessary choose nearest feasible boundaries with >=5 distinct cases per band.
    """
    levels = sorted(hist)
    total = sum(hist.values())
    prefix = []
    n = 0
    for level in levels:
        n += hist[level]
        prefix.append(n)
    best = None
    for i in range(len(levels) - 2):
        if prefix[i] < 5:
            continue
        for j in range(i + 2, len(levels)):
            low, middle, high = (
                prefix[i],
                prefix[j - 1] - prefix[i],
                total - prefix[j - 1],
            )
            if min(low, middle, high) >= 5:
                # Choose a low upper boundary near p50 and high lower boundary near p99.
                # Distance to each tied quantile interval is zero if it contains the target.
                def distance(k, target):
                    lo = (prefix[k - 1] if k else 0) / total
                    hi = prefix[k] / total
                    return max(lo - target, target - hi, 0)

                candidate = (
                    distance(i, 0.50) + distance(j, 0.99),
                    abs(prefix[i] / total - 0.50) + abs(prefix[j - 1] / total - 0.99),
                    levels[i],
                    levels[j],
                )
                if best is None or candidate < best:
                    best = candidate
    require(
        best is not None,
        "Degree distribution cannot supply three distinct bands of five eligible events",
    )
    _, _, low_max, high_min = best
    return low_max, high_min


def top_sources(source_articles):
    # Stable hexadecimal hash breaks equal-count ties across DB collations.
    # This is not a security use of MD5; check collisions explicitly.
    rows = [
        dict(source=s, total=len(a), tie_key=hashlib.md5(s.encode("utf-8")).hexdigest())
        for s, a in source_articles.items()
    ]
    require(
        len({r["tie_key"] for r in rows}) == len(rows),
        "Unexpected source tie-key collision",
    )
    return sorted(rows, key=lambda r: (-r["total"], r["tie_key"]))[:10]


def profile(folder=ROOT, counts=COUNTS):
    """Independent reference from files; compact integer pair keys avoid storing
    millions of duplicate strings/sets. The graph is NOT read from any DBMS.
    """
    print("Profiling events and articles...", flush=True)
    ids, us = [], bytearray()
    for row in records(folder, "events"):
        ids.append(row["event_id"])
        us.append(row["country_code"] == "US")
    event_rank = {eid: i for i, eid in enumerate(ids)}
    require(
        len(ids) == len(event_rank) == counts[0], "Event count or uniqueness mismatch"
    )
    article_rank, urls = {}, []
    for row in records(folder, "articles"):
        aid = row["article_id"]
        require(aid not in article_rank, "Duplicate article ID")
        article_rank[aid] = len(urls)
        urls.append(row["url"])
    width = len(urls)
    require(width == counts[1], "Article count mismatch")
    degree = array("I", [0]) * len(ids)
    article_us = array("I", [0]) * width
    article_occ = array("I", [0]) * width
    pairs = set()
    raw_count = 0
    print("Profiling distinct edges and mention multiplicities...", flush=True)
    for m in records(folder, "mentions"):
        e, a = event_rank[m["event_id"]], article_rank[m["article_id"]]
        raw_count += 1
        article_occ[a] += 1
        key = e * width + a
        if key not in pairs:
            pairs.add(key)
            degree[e] += 1
            article_us[a] += us[e]
        if raw_count % 500_000 == 0:
            print(f"  {raw_count:,} mentions read", flush=True)
    require(raw_count == counts[2] and all(degree), "Mention count or linkage mismatch")
    eligible = bytearray(len(ids))
    for key in pairs:
        e, a = divmod(key, width)
        if article_us[a] > us[e]:
            eligible[e] = 1
    hist_all = Counter(degree)
    hist = Counter(degree[e] for e in range(len(ids)) if eligible[e])
    low_max, high_min = degree_bands(hist)
    groups = {g: [] for g in BANDS}
    for e, d in enumerate(degree):
        if eligible[e]:
            group = "low" if d <= low_max else "high" if d >= high_min else "medium"
            groups[group].append(e)
    print(f"Eligible events: {sum(hist.values()):,} / {len(ids):,}", flush=True)
    print(f"Bands: low <= {low_max}; medium between; high >= {high_min}", flush=True)
    rng = random.Random(SEED)
    chosen = []
    for group in BANDS:
        population = groups[group]
        rng.shuffle(population)  # reproducible tie ordering, not performance-based
        population.sort(key=lambda e: degree[e])
        # Five rank-spanning positions, including extremes; not a random population estimate.
        positions = [i * (len(population) - 1) // 4 for i in range(5)]
        require(len(set(positions)) == 5, "Insufficient cases")
        for i, pos in enumerate(positions):
            e = population[pos]
            chosen.append(
                dict(
                    group=group,
                    rank=i + 1,
                    event_id=ids[e],
                    distinct_articles=int(degree[e]),
                    population=len(population),
                    representative_B=(i == 2),
                )
            )
    del groups
    selected = {event_rank[c["event_id"]]: c for c in chosen}
    selected_articles = {e: set() for e in selected}
    for key in pairs:
        e, a = divmod(key, width)
        if e in selected:
            selected_articles[e].add(a)
    article_seeds = defaultdict(list)
    for e, articles in selected_articles.items():
        for a in articles:
            article_seeds[a].append(e)
    related_all = {e: set() for e in selected}
    for key in pairs:
        e, a = divmod(key, width)
        for seed in article_seeds.get(a, ()):
            if seed != e:
                related_all[seed].add(e)
    del pairs, article_us, eligible
    seed_ids = {c["event_id"]: c for c in chosen}
    related_to_b = defaultdict(list)
    for e, case in selected.items():
        case["expected_Q4"] = sorted({urls[a] for a in selected_articles[e]})
        require(
            len(case["expected_Q4"]) == case["distinct_articles"],
            "Article URLs are not unique for a selected case",
        )
        case["expected_Q5"] = sorted(ids[k] for k in related_all[e] if us[k])
        require(case["expected_Q5"], "Selected event has no other related US event")
        case["unique_other_events_before_country_filter"] = len(related_all[e])
        case["related_us_events"] = len(case["expected_Q5"])
        case["raw_two_hop_paths_before_filters"] = 0
        case["seed_mention_occurrences"] = 0
        if case["representative_B"]:
            for event_id in case["expected_Q5"]:
                related_to_b[event_id].append(case["event_id"])
    source_articles = {
        c["event_id"]: defaultdict(set) for c in chosen if c["representative_B"]
    }
    print("Computing independent expected answers and raw path counts...", flush=True)
    for m in records(folder, "mentions"):
        e = m["event_id"]
        if e in seed_ids:
            c = seed_ids[e]
            c["seed_mention_occurrences"] += 1
            # Each seed mention occurrence can pair with every mention of that article.
            c["raw_two_hop_paths_before_filters"] += article_occ[
                article_rank[m["article_id"]]
            ]
        for seed in related_to_b.get(e, ()):
            source_articles[seed][m["source"]].add(article_rank[m["article_id"]])
    for c in chosen:
        if c["representative_B"]:
            coverage = source_articles[c["event_id"]]
            c["expected_B"] = top_sources(coverage)
            c["B_source_groups"] = len(coverage)
            c["B_distinct_source_article_pairs"] = sum(map(len, coverage.values()))
            require(c["expected_B"], "Empty combined reference")
        print(
            f"{c['group']:6} {c['event_id']} | articles={c['distinct_articles']:,} "
            f"| raw paths={c['raw_two_hop_paths_before_filters']:,} | related US={c['related_us_events']:,}"
            f"{' | B case' if c['representative_B'] else ''}",
            flush=True,
        )
    return dict(
        selection_seed=SEED,
        eligibility="at least one other US event sharing an article",
        degree_definition="distinct article IDs per event",
        sampling="five evenly spaced ranks including extremes within each degree band; seeded shuffle breaks degree ties; third case used for B",
        low_max=low_max,
        high_min=high_min,
        eligible_events=sum(hist.values()),
        degree_histogram_all=dict(sorted(hist_all.items())),
        degree_histogram_eligible=dict(sorted(hist.items())),
        cases=chosen,
    )


# A: exact logical Q4 and Q5 from the formal benchmark, with parameterized seed.
SQL_Q4 = """SELECT DISTINCT a.url FROM articles a JOIN mentions m
ON a.article_id=m.article_id WHERE m.event_id=%s"""
SQL_Q5 = """SELECT DISTINCT e.event_id FROM mentions m1 JOIN mentions m2
ON m1.article_id=m2.article_id JOIN events e ON e.event_id=m2.event_id
WHERE m1.event_id=%s AND e.event_id<>%s AND e.country_code='US' """
AQL_Q4 = "FOR a IN 1..1 INBOUND @start mentions RETURN DISTINCT a.url"
AQL_Q5 = """FOR a IN 1..1 INBOUND @start mentions
FOR e IN 1..1 OUTBOUND a._id mentions FILTER e.event_id != @event
FILTER e.country_code == "US" RETURN DISTINCT e.event_id"""
SURREAL_Q4 = "SELECT VALUE array::group(<-mentions<-articles.url) FROM ONLY $start;"
SURREAL_Q5 = """SELECT VALUE event_id FROM array::group($start<-mentions<-articles->mentions->events)
WHERE country_code='US' AND event_id != $seed;"""

# B: same related-event set and one distinct (source, article_id) count per source.
# Identical top-10 tie rule in each engine (hex MD5, not a security application).
SQL_RANK = """SELECT source,total,md5(source) AS tie_key FROM (
SELECT m.source,COUNT(DISTINCT m.article_id) AS total FROM mentions m
WHERE {predicate} GROUP BY m.source) AS ranked
ORDER BY total DESC,md5(source) COLLATE "C" ASC LIMIT 10"""
SQL_B_SPLIT = SQL_RANK.format(predicate="m.event_id = ANY(%s)")
SQL_B_COMBINED = SQL_RANK.format(predicate="m.event_id IN (" + SQL_Q5 + ")")
AQL_RANK = """FOR event_id IN {target}
    FOR m IN mentions FILTER m._to == CONCAT("events/", event_id)
    COLLECT source=m.source INTO ids=m.article_id
    LET total=LENGTH(UNIQUE(ids))
    LET tie_key=MD5(source)
    SORT total DESC, tie_key ASC LIMIT 10
    RETURN {{source:source,total:total,tie_key:tie_key}}"""
AQL_B_SPLIT = AQL_RANK.format(target="@related")
AQL_B_COMBINED = "LET related = (" + AQL_Q5 + ")\n" + AQL_RANK.format(target="related")
SURREAL_RANK = """SELECT source,total,crypto::md5(source) AS tie_key FROM (
SELECT source,count() AS total FROM (
    SELECT source,article_id FROM mentions WHERE out IN $related
    GROUP BY source,article_id
) GROUP BY source
) ORDER BY total DESC,tie_key ASC LIMIT 10;"""
# LET binds the graph result once on the server. It returns no intermediate rows.
# SDK 3.x .execute() retrieves all statement results in one query submission.
SURREAL_B_COMBINED = (
    "LET $related = ("
    + SURREAL_Q5.replace("VALUE event_id", "VALUE id").rstrip(";")
    + ");\n"
    + SURREAL_RANK
)
QUERIES = {
    engine: {"Q4": q4, "Q5": q5, "B_split_rank": split, "B_combined": combined}
    for engine, q4, q5, split, combined in (
        ("postgres", SQL_Q4, SQL_Q5, SQL_B_SPLIT, SQL_B_COMBINED),
        ("arangodb", AQL_Q4, AQL_Q5, AQL_B_SPLIT, AQL_B_COMBINED),
        ("surrealdb", SURREAL_Q4, SURREAL_Q5, SURREAL_RANK, SURREAL_B_COMBINED),
    )
}


def flat_answer(rows, field):
    require(isinstance(rows, list), f"Unexpected {field} response type")
    return sorted(r[field] if isinstance(r, dict) else r for r in rows)


def check_rank(rows, expected):
    require(isinstance(rows, list), "Unexpected rank response type")
    normalized = [
        dict(source=r["source"], total=r["total"], tie_key=r["tie_key"]) for r in rows
    ]
    require(
        normalized == expected,
        "Combined workload answer or deterministic order mismatch",
    )


@contextmanager
def connect(engine):
    # Use the same drivers, endpoints and existing databases as the formal run.
    # Imports are local so the independent reference functions can be unit tested.
    if engine == "postgres":
        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(
            host="127.0.0.1",
            port=5433,
            dbname="multimodel",
            user="benchmark",
            password=os.environ["POSTGRES_PASSWORD"],
            autocommit=True,
            row_factory=dict_row,
            prepare_threshold=None,
        ) as db:
            db.execute("SET search_path TO gdelt_1000000")
            db.execute("SET default_transaction_read_only = on")
            settings = {
                r["name"]: r["setting"]
                for r in db.execute("""SELECT name,setting FROM pg_settings WHERE name IN
                ('server_version','fsync','full_page_writes','synchronous_commit','shared_buffers','work_mem','max_parallel_workers_per_gather')""").fetchall()
            }

            def read(op, seed):
                return db.execute(
                    SQL_Q4 if op == "Q4" else SQL_Q5,
                    (seed,) if op == "Q4" else (seed, seed),
                ).fetchall()

            def rank(ids):
                return db.execute(SQL_B_SPLIT, (ids,)).fetchall()

            def combined(seed):
                return db.execute(SQL_B_COMBINED, (seed, seed)).fetchall()

            yield read, rank, combined, settings
    elif engine == "arangodb":
        from arango import ArangoClient

        client = ArangoClient(hosts="http://127.0.0.1:8529")
        try:
            db = client.db(
                "gdelt_1000000",
                username="root",
                password=os.environ["ARANGO_ROOT_PASSWORD"],
            )

            def run(q, **params):
                return list(db.aql.execute(q, bind_vars=params, cache=False))

            def read(op, seed):
                return (
                    run(AQL_Q4, start=f"events/{seed}")
                    if op == "Q4"
                    else run(AQL_Q5, start=f"events/{seed}", event=seed)
                )

            def rank(ids):
                return run(AQL_B_SPLIT, related=ids)

            def combined(seed):
                return run(AQL_B_COMBINED, start=f"events/{seed}", event=seed)

            yield (
                read,
                rank,
                combined,
                {"server_version": db.version(), "query_result_cache": False},
            )
        finally:
            client.close()
    else:
        from surrealdb import RecordID, Surreal

        settings = {
            "server_version": cmd(
                "docker", "exec", "multimodel-surrealdb", "/surreal", "version"
            )
        }
        with Surreal("ws://127.0.0.1:8001") as db:
            db.signin(
                {
                    "username": os.environ["SURREAL_USER"],
                    "password": os.environ["SURREAL_PASS"],
                }
            )
            db.use("gdelt", "gdelt_1000000")

            def read(op, seed):
                start = RecordID("events", seed)
                if op == "Q4":
                    return db.query(SURREAL_Q4, {"start": start}).first()
                return db.query(SURREAL_Q5, {"start": start, "seed": seed}).first()

            def rank(ids):
                return db.query(
                    SURREAL_RANK, {"related": [RecordID("events", i) for i in ids]}
                ).first()

            def combined(seed):
                results = db.query(
                    SURREAL_B_COMBINED,
                    {"start": RecordID("events", seed), "seed": seed},
                ).execute()
                require(
                    len(results) == 2, "Unexpected SurrealQL combined statement result"
                )
                return results[-1]

            yield read, rank, combined, settings


RAW_FIELDS = (
    "experiment",
    "engine",
    "size",
    "group",
    "event_id",
    "operation",
    "run",
    "warmup",
    "elapsed_ms",
    "result_count",
    "query_submissions",
    "intermediate_ids",
    "intermediate_ids_resent",
    "status",
)
SUMMARY_FIELDS = (
    "experiment",
    "engine",
    "size",
    "group",
    "event_id",
    "operation",
    "n",
    "result_count",
    "query_submissions",
    "intermediate_ids",
    "intermediate_ids_resent",
    "mean_ms",
    "sd_ms",
    "median_ms",
    "min_ms",
    "max_ms",
)


def execute_case(experiment, op, case, read, rank, combined):
    seed = case["event_id"]
    intermediate = None
    if experiment == "A":
        start = perf_counter()
        rows = read(op, seed)
        ms = (perf_counter() - start) * 1000
        require(
            flat_answer(rows, "url" if op == "Q4" else "event_id")
            == case["expected_" + op],
            f"{op} answer mismatch",
        )
        submissions, transferred = 1, 0
    else:
        start = perf_counter()
        if op == "split":
            # Use ACTUAL returned IDs, not the precomputed reference, in request 2.
            intermediate = [
                r["event_id"] if isinstance(r, dict) else r for r in read("Q5", seed)
            ]
            rows = rank(intermediate)
            submissions, transferred = 2, len(intermediate)
        else:
            rows = combined(seed)
            submissions, transferred = 1, 0
        ms = (perf_counter() - start) * 1000
        if intermediate is not None:
            require(
                sorted(intermediate) == case["expected_Q5"],
                "Split intermediate answer mismatch",
            )
        check_rank(rows, case["expected_B"])
    return ms, len(rows), submissions, transferred


def summarize(path, dest, experiment, cases):
    expected_cases = {
        c["event_id"]: c for c in cases if experiment == "A" or c["representative_B"]
    }
    ops = ("Q4", "Q5") if experiment == "A" else ("split", "combined")
    expected_keys = {
        (engine, event, op)
        for engine in ENGINES
        for event in expected_cases
        for op in ops
    }
    groups = defaultdict(dict)
    with path.open(newline="", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            key = r["engine"], int(r["event_id"]), r["operation"]
            run = int(r["run"])
            require(
                key in expected_keys
                and r["experiment"] == experiment
                and int(r["size"]) == SIZE,
                f"Unexpected row {key}",
            )
            c = expected_cases[key[1]]
            result_count = (
                len(c["expected_" + key[2]])
                if experiment == "A"
                else len(c["expected_B"])
            )
            transferred = (
                len(c["expected_Q5"]) if experiment == "B" and key[2] == "split" else 0
            )
            require(
                r["group"] == c["group"]
                and r["status"] == "pass"
                and r["warmup"] == str(run == 1),
                f"Failed/invalid row {key}/{run}",
            )
            require(
                int(r["result_count"]) == result_count
                and int(r["intermediate_ids"]) == transferred
                and int(r["intermediate_ids_resent"]) == transferred,
                "Result or intermediate count mismatch",
            )
            require(
                int(r["query_submissions"]) == (2 if transferred else 1),
                "Query submission mismatch",
            )
            require(
                math.isfinite(float(r["elapsed_ms"]))
                and float(r["elapsed_ms"]) >= 0
                and run not in groups[key],
                "Invalid or duplicate measurement",
            )
            groups[key][run] = r
    require(set(groups) == expected_keys, "Incomplete workload combinations")
    with dest.open("x", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=SUMMARY_FIELDS)
        w.writeheader()
        for key in sorted(groups):
            runs = groups[key]
            require(set(runs) == set(range(1, RUNS + 1)), f"Missing repetitions {key}")
            times = [float(runs[i]["elapsed_ms"]) for i in range(2, RUNS + 1)]
            fields = {k: runs[2][k] for k in SUMMARY_FIELDS if k in RAW_FIELDS}
            w.writerow(
                dict(
                    fields,
                    n=len(times),
                    mean_ms=mean(times),
                    sd_ms=stdev(times),
                    median_ms=median(times),
                    min_ms=min(times),
                    max_ms=max(times),
                )
            )
    return len(groups), sum(map(len, groups.values())), len(groups) * (RUNS - 1)


def run_experiment(experiment, cases, folder, meta, save):
    ops = ("Q4", "Q5") if experiment == "A" else ("split", "combined")
    selected = [c for c in cases if experiment == "A" or c["representative_B"]]
    require(
        len(selected) == (15 if experiment == "A" else 3),
        "Unexpected number of selected cases",
    )
    meta["experiments"][experiment] = {
        "status": "running",
        "settings": {},
        "resources": {},
    }
    save()
    raw_path = folder / f"raw_{experiment}.csv"
    with raw_path.open("x", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=RAW_FIELDS)
        writer.writeheader()
        f.flush()
        for engine in ENGINES:
            compose("stop", *ENGINES)
            compose("start", "--wait", engine)
            others = set(cmd("docker", "ps", "--format", "{{.Names}}").splitlines()) - {
                f"multimodel-{engine}"
            }
            require(not others, f"Unexpected running containers: {sorted(others)}")
            info = json.loads(cmd("docker", "inspect", f"multimodel-{engine}"))[0][
                "HostConfig"
            ]
            resource = {k: info.get(k) for k in RES_KEYS}
            require(
                resource == meta["formal_resources"][engine],
                f"{engine} resource configuration changed since formal benchmark",
            )
            meta["experiments"][experiment]["resources"][engine] = resource
            with connect(engine) as (read, rank, combined, settings):
                original = meta["formal_settings"][engine]
                require(
                    all(settings[k] == original[k] for k in settings if k in original),
                    f"{engine} settings changed since formal benchmark",
                )
                meta["experiments"][experiment]["settings"][engine] = settings
                save()
                for case in selected:
                    times = defaultdict(list)
                    # Alternate B strategy order per pair, reversing the starting order
                    # by group rank. Same sequence across engines; A keeps Q4 then Q5.
                    for run in range(1, RUNS + 1):
                        sequence = (
                            ops
                            if experiment == "A"
                            or (run + BANDS.index(case["group"])) % 2
                            else ops[::-1]
                        )
                        for op in sequence:
                            row = dict(
                                experiment=experiment,
                                engine=engine,
                                size=SIZE,
                                group=case["group"],
                                event_id=case["event_id"],
                                operation=op,
                                run=run,
                                warmup=(run == 1),
                            )
                            try:
                                ms, count, submissions, transferred = execute_case(
                                    experiment, op, case, read, rank, combined
                                )
                                row.update(
                                    elapsed_ms=ms,
                                    result_count=count,
                                    query_submissions=submissions,
                                    intermediate_ids=transferred,
                                    intermediate_ids_resent=transferred,
                                    status="pass",
                                )
                            except BaseException:
                                row["status"] = "failed"
                                writer.writerow(row)
                                f.flush()
                                print(
                                    f"STOP: {experiment}/{engine}/{case['event_id']}/{op}/{run}",
                                    flush=True,
                                )
                                raise
                            writer.writerow(row)
                            f.flush()
                            if run > 1:
                                times[op].append(ms)
                    for op in ops:
                        print(
                            f"{experiment} {engine:9} {case['group']:6} {case['event_id']} {op:8}: {mean(times[op]):.3f} ms (SD {stdev(times[op]):.3f}) | PASS",
                            flush=True,
                        )
    counts = summarize(
        raw_path, folder / f"summary_{experiment}.csv", experiment, cases
    )
    require(
        counts == ((90, 540, 450) if experiment == "A" else (18, 108, 90)),
        f"Unexpected measurement totals {counts}",
    )
    meta["experiments"][experiment].update(
        status="passed", combinations=counts[0], timed=counts[1], measured=counts[2]
    )
    save()
    print(
        f"EXPERIMENT {experiment} PASSED: {counts[0]} combinations, {counts[1]} executions, {counts[2]} retained",
        flush=True,
    )


def main():
    from dotenv import load_dotenv

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("formal_metadata", type=Path)
    parser.add_argument("--experiment", choices=("A", "B", "both"), default="both")
    parser.add_argument(
        "--cases",
        type=Path,
        help="Frozen cases.json from a completed Experiment A; required for B-only",
    )
    args = parser.parse_args()
    require(
        args.experiment != "B" or args.cases is not None,
        "B-only requires --cases from A",
    )
    require(args.experiment == "B" or args.cases is None, "--cases is only for B-only")
    load_dotenv(".env")
    formal = json.loads(args.formal_metadata.read_text(encoding="utf-8"))
    require(
        formal["kind"] == "formal" and formal["status"] == "passed",
        "Provide the passed formal benchmark metadata",
    )
    fingerprints = {table: digest(ROOT / f"{table}.jsonl") for table in TABLES}
    require(
        fingerprints == formal["dataset_sha256"][str(SIZE)],
        "Prepared dataset fingerprint changed",
    )
    drivers = {p: version(p) for p in DRIVERS}
    require(
        drivers == formal["drivers"], "Driver versions changed since formal benchmark"
    )
    services = set(cmd("docker", "compose", "ps", "-a", "--services").splitlines())
    require(set(ENGINES) <= services, "Missing container; none will be created")
    initial = set(
        cmd("docker", "compose", "ps", "--status", "running", "--services").splitlines()
    ) & set(ENGINES)
    others = set(cmd("docker", "ps", "--format", "{{.Names}}").splitlines()) - {
        f"multimodel-{e}" for e in ENGINES
    }
    require(
        not others,
        f"Other containers running: {sorted(others)}. Stop them yourself if appropriate.",
    )
    tag = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    folder = Path("results") / ("extensions_" + tag)
    folder.mkdir(parents=True, exist_ok=False)
    meta = dict(
        kind="supplementary_read_only",
        status="preparing",
        formal_sha256=digest(args.formal_metadata),
        formal_git_commit=formal["git_commit"],
        git_commit=cmd("git", "rev-parse", "HEAD"),
        git_status=cmd("git", "status", "--short"),
        script_sha256=digest(Path(__file__)),
        dataset_sha256=fingerprints,
        drivers=drivers,
        formal_resources=formal["resources"],
        formal_settings=formal["settings"][str(SIZE)],
        hardware=cmd("lscpu"),
        memory=cmd("free", "-h"),
        disk_before=cmd("df", "-h", "/mnt/c", "/mnt/d"),
        runs=RUNS,
        warmup=1,
        timing="client-observed complete retrieval; connection, reference computation, validation and logging excluded",
        query_submissions="logical database API submissions, not physical network packets or cursor batches",
        tie_policy="count DESC, lowercase MD5 hex of UTF-8 source ASC; exact top 10, or fewer if fewer sources",
        timeout_policy="driver/server defaults; stop on error; no retry",
        order="engine, frozen case order, paired repetitions; B alternates strategy order",
        postgres_preparation="disabled automatic preparation to avoid sharing generic plans across seed cases",
        experiments={},
    )

    def save():
        save_json(folder / "metadata.json", meta)

    save()
    save_json(folder / "queries.json", QUERIES)
    print("Extension output:", folder, flush=True)
    try:
        compose("stop", *ENGINES)
        if args.experiment == "B":
            frozen = json.loads(args.cases.read_text(encoding="utf-8"))
            require(
                frozen["dataset_sha256"] == fingerprints
                and frozen["formal_sha256"] == meta["formal_sha256"],
                "Frozen cases provenance mismatch",
            )
            a_meta = json.loads(
                (args.cases.parent / "metadata.json").read_text(encoding="utf-8")
            )
            require(
                a_meta["experiments"]["A"]["status"] == "passed",
                "Experiment A has not passed",
            )
            require(
                a_meta["cases_sha256"] == digest(args.cases),
                "Frozen case file changed after A",
            )
        else:
            frozen = profile()
            frozen.update(
                dataset_sha256=fingerprints, formal_sha256=meta["formal_sha256"]
            )
        save_json(folder / "cases.json", frozen)
        meta["cases_sha256"] = digest(folder / "cases.json")
        meta["status"] = "running"
        save()
        for exp in ("A", "B") if args.experiment == "both" else (args.experiment,):
            run_experiment(exp, frozen["cases"], folder, meta, save)
        meta["status"] = "passed"
        save()
    except BaseException as error:
        meta["status"] = "failed"
        meta["error_type"] = type(error).__name__
        for state in meta["experiments"].values():
            if state["status"] == "running":
                state["status"] = "failed"
        save()
        print("Partial evidence preserved:", folder, flush=True)
        raise
    finally:
        # Read-only: restore original container running state even on failure.
        compose("stop", *ENGINES)
        if initial:
            compose("start", "--wait", *(e for e in ENGINES if e in initial))
        meta["disk_after"] = cmd("df", "-h", "/mnt/c", "/mnt/d")
        save()
    archive = folder.with_suffix(".zip")
    with ZipFile(archive, "x", compression=ZIP_DEFLATED) as z:
        for path in sorted(folder.iterdir()):
            if path.is_file():
                z.write(path, path.name)
        z.write(Path(__file__), "source/benchmark_extensions.py")
    print("EXTENSIONS PASSED. Original benchmark unchanged.", flush=True)
    print("Upload:", archive.resolve(), flush=True)


if __name__ == "__main__":
    main()
