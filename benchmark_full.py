"""Formal four-scale benchmark using the already validated benchmark.py.

Run from the existing project root. No loading, schema changes or deletion of
existing datasets/results. Only the reserved insert and review-status write
workloads in benchmark.py modify records, and those are verified and restored.
"""

import csv
import json
from datetime import UTC, datetime
from pathlib import Path
from statistics import mean, median, stdev
from uuid import uuid4

import benchmark as b

SOURCES = (
    "benchmark.py",
    "benchmark_full.py",
    "load_scaled_data.py",
    "prepare_scaled_data.py",
    "requirements.txt",
    "compose.yaml",
)
TABLES = ("events", "articles", "mentions")
RAW_FIELDS = (
    "engine",
    "size",
    "operation",
    "run",
    "warmup",
    "elapsed_ms",
    "result_count",
    "status",
)


def summarize(raw_path, summary_path, expected_counts):
    """Check every expected run before calculating statistics."""
    groups = {}
    with raw_path.open(newline="", encoding="utf-8") as file:
        for row in csv.DictReader(file):
            key = row["engine"], int(row["size"]), row["operation"]
            run = int(row["run"])
            b.require(row["status"] == "pass", f"Failed measurement: {key}/{run}")
            b.require(
                row["warmup"] == str(run == 1), f"Incorrect warmup flag: {key}/{run}"
            )
            count = (
                100 if key[2].startswith("W") else expected_counts[str(key[1])][key[2]]
            )
            b.require(
                int(row["result_count"]) == count, f"Result count mismatch: {key}/{run}"
            )
            time_ms = float(row["elapsed_ms"])
            b.require(0 <= time_ms < float("inf"), f"Invalid latency: {key}/{run}")
            runs = groups.setdefault(key, {})
            b.require(run not in runs, f"Duplicate run: {key}/{run}")
            runs[run] = time_ms
    expected_keys = {
        (engine, size, op) for engine in b.ENGINES for size in b.SIZES for op in b.OPS
    }
    b.require(
        set(groups) == expected_keys, "Incomplete or unexpected workload combinations"
    )
    fields = (
        "engine",
        "size",
        "operation",
        "n",
        "result_count",
        "mean_ms",
        "sd_ms",
        "median_ms",
        "min_ms",
        "max_ms",
    )
    # A new run owns this path; never replace an existing result file.
    with summary_path.open("x", newline="", encoding="utf-8") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        for engine in b.ENGINES:
            for size in b.SIZES:
                for op in b.OPS:
                    key = engine, size, op
                    runs = groups[key]
                    b.require(
                        set(runs) == set(range(1, b.RUNS + 1)),
                        f"Missing repetitions: {key}",
                    )
                    values = [runs[i] for i in range(2, b.RUNS + 1)]
                    count = (
                        100 if op.startswith("W") else expected_counts[str(size)][op]
                    )
                    writer.writerow(
                        dict(
                            engine=engine,
                            size=size,
                            operation=op,
                            n=len(values),
                            result_count=count,
                            mean_ms=mean(values),
                            sd_ms=stdev(values),
                            median_ms=median(values),
                            min_ms=min(values),
                            max_ms=max(values),
                        )
                    )
    total = sum(len(runs) for runs in groups.values())
    return len(groups), total, total - len(groups)


def main():
    b.load_dotenv(".env")
    b.require(
        b.RUNS == 6 and len(b.ENGINES) == 3 and len(b.SIZES) == 4 and len(b.OPS) == 8,
        "Unexpected workload dimensions",
    )
    # Require the timing code and relevant setup files to match the saved commit.
    for name in SOURCES:
        b.cmd("git", "ls-files", "--error-unmatch", name)
    b.require(
        not b.cmd("git", "diff", "HEAD", "--", *SOURCES),
        "Commit the benchmark and setup files before the formal run",
    )
    services = set(b.cmd("docker", "compose", "ps", "-a", "--services").splitlines())
    b.require(set(b.ENGINES) <= services, "Missing project container; not creating one")
    initial = b.running().intersection(b.ENGINES)
    tag = datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ") + "_" + uuid4().hex[:8]
    folder = Path("results") / ("formal_" + tag)
    folder.mkdir(parents=True, exist_ok=False)
    meta = {
        "kind": "formal",
        "status": "preparing",
        "engines": list(b.ENGINES),
        "sizes": list(b.SIZES),
        "operations": list(b.OPS),
        "runs": b.RUNS,
        "warmup": 1,
        "git_commit": b.cmd("git", "rev-parse", "HEAD"),
        "git_status": b.cmd("git", "status", "--short"),
        "source_sha256": {name: b.digest(Path(name)) for name in SOURCES},
        "platform": b.platform.platform(),
        "cpu_count": b.os.cpu_count(),
        "hardware": b.cmd("lscpu"),
        "memory": b.cmd("free", "-h"),
        "disk_before": b.cmd("df", "-h", "/mnt/c", "/mnt/d"),
        "drivers": {p: b.version(p) for p in ("psycopg", "python-arango", "surrealdb")},
        "direct_event": b.DIRECT,
        "graph_event": b.GRAPH,
        "filter": ["US", "04", "2026-01-01", "2027-01-01"],
        "order": "engine, ascending dataset size, operation, repetition",
        "timing": "client-observed complete result or acknowledged write; validation and cleanup excluded",
        "timeout_policy": "existing driver and server defaults; stop on error; no automatic retry",
        "dataset_sha256": {},
        "expected_read_counts": {},
        "update_originals": {},
        "settings": {},
        "resources": {},
        "other_running_containers": {},
    }

    def save():
        (folder / "metadata.json").write_text(
            json.dumps(meta, indent=2) + "\n", encoding="utf-8"
        )

    save()
    print("Formal output:", folder, flush=True)
    switched = False
    try:
        # Compute all reference answers before timing. Stream the JSONL via the
        # pilot's reference function; retain only the query answers and write IDs.
        references = {}
        for size in b.SIZES:
            print(f"Preparing reference answers for {size:,} events...", flush=True)
            expected, updates = b.reference(size)
            references[size] = expected, updates
            meta["expected_read_counts"][str(size)] = {
                op: len(rows) for op, rows in expected.items()
            }
            meta["update_originals"][str(size)] = updates
            meta["dataset_sha256"][str(size)] = {
                table: b.digest(b.ROOT / str(size) / f"{table}.jsonl")
                for table in TABLES
            }
            meta["settings"][str(size)] = {}
            save()
            print(
                "Expected read counts:",
                meta["expected_read_counts"][str(size)],
                flush=True,
            )
        reserved = b.reserved_events()
        meta["reserved_events"] = reserved
        meta["status"] = "running"
        save()
        with (folder / "raw.csv").open("x", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(RAW_FIELDS)
            file.flush()

            def record(engine, size, op, run, elapsed, count, status):
                writer.writerow(
                    (engine, size, op, run, run == 1, elapsed, count, status)
                )
                file.flush()
                save()

            for engine in b.ENGINES:
                switched = True
                b.compose("stop", *b.ENGINES)
                b.compose("start", "--wait", engine)
                b.require(
                    b.running().intersection(b.ENGINES) == {engine},
                    "Project isolation failed",
                )
                host = json.loads(b.cmd("docker", "inspect", f"multimodel-{engine}"))[
                    0
                ]["HostConfig"]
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
                others = set(
                    b.cmd("docker", "ps", "--format", "{{.Names}}").splitlines()
                ) - {f"multimodel-{engine}"}
                meta["other_running_containers"][engine] = sorted(others)
                save()
                b.require(
                    not others,
                    f"Other containers are running: {sorted(others)}. Stop them yourself if safe before a new formal run.",
                )
                for size in b.SIZES:
                    print(f"\n=== {engine} | {size:,} events ===", flush=True)
                    expected, updates = references[size]
                    # The verified pilot function retains its original timing,
                    # correctness checks and restoration procedure unchanged.
                    b.test_workload(
                        engine,
                        size,
                        expected,
                        updates,
                        reserved,
                        record,
                        {"settings": meta["settings"][str(size)]},
                    )
        counts = summarize(
            folder / "raw.csv", folder / "summary.csv", meta["expected_read_counts"]
        )
        b.require(counts == (96, 576, 480), f"Unexpected experiment counts: {counts}")
        meta["combinations"], meta["timed_executions"], meta["measured_executions"] = (
            counts
        )
        meta["disk_after"] = b.cmd("df", "-h", "/mnt/c", "/mnt/d")
        b.compose("stop", *b.ENGINES)
        if initial:
            b.compose("start", "--wait", *(e for e in b.ENGINES if e in initial))
        meta["status"] = "passed"
        save()
    except BaseException as error:
        meta["status"] = "failed_inspect_before_retry"
        meta["error_type"] = type(error).__name__
        save()
        print(f"STOP: preserved evidence in {folder}.", flush=True)
        if switched:
            print(
                "Inspect the failed operation and write IDs before retrying. Containers left as-is.",
                flush=True,
            )
        raise
    print("FORMAL BENCHMARK PASSED:", folder, flush=True)
    print("96 combinations; 576 timed executions; 480 measured executions.", flush=True)


if __name__ == "__main__":
    main()
