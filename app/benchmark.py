"""Times five fixed DuckDB queries over the Iceberg changelog tables, in several states.

  python benchmark.py save before       remember the tables as they are now
  python benchmark.py run               time every saved state

Iceberg never changes a file in place, so an older state can still be queried after compaction.
All states are timed in one go, in shuffled order, so a slow moment on the laptop hits them all.

Every run opens a new DuckDB connection, so it pays for reading Iceberg metadata and
opening files each time, like a new query would. Files are in the OS cache (warm).
"""
import json
import math
import random
import statistics
import sys
import time
from pathlib import Path

import duckdb

from lake import open_catalog

RUNS, WARMUPS = 100, 5
RESULTS = Path("/results/benchmark")
STATES = RESULTS / "states.json"

QUERIES = {
    "transfers per minute": """
        SELECT date_trunc('minute', created_at) AS minute, count(*), sum(amount_cents)
        FROM {transfers} GROUP BY 1 ORDER BY 1""",
    "top 10 senders": """
        SELECT from_account, sum(amount_cents) AS sent FROM {transfers}
        GROUP BY 1 ORDER BY sent DESC, 1 LIMIT 10""",
    "10 biggest balances now": """
        SELECT id, arg_max(balance_cents, cdc_lsn) AS balance FROM {accounts}
        GROUP BY id HAVING arg_max(cdc_op, cdc_lsn) <> 'delete' ORDER BY balance DESC, id LIMIT 10""",
    "one account's history": """
        SELECT version, balance_cents, cdc_op FROM {accounts} WHERE id = 42 ORDER BY cdc_lsn""",
    "changes in a 5 minute window": """
        SELECT cdc_op, count(*) FROM {accounts}
        WHERE cdc_ts >= TIMESTAMPTZ '{start}' AND cdc_ts < TIMESTAMPTZ '{start}' + INTERVAL 5 MINUTE
        GROUP BY 1 ORDER BY 1""",
}


def percentile(values, q):
    """Nearest rank: the smallest value that at least q of the runs are at or below."""
    ordered = sorted(values)
    return ordered[math.ceil(q * len(ordered)) - 1]


def connect():
    con = duckdb.connect()
    con.execute("LOAD iceberg; SET threads=4; SET TimeZone='UTC'")
    return con


def save(label):
    """Note where the tables' metadata is now, and how many files and manifests they have."""
    RESULTS.mkdir(parents=True, exist_ok=True)
    states = {} if label == "before" else json.loads(STATES.read_text())
    states[label] = {}
    for name in ("accounts", "transfers"):
        table = open_catalog().load_table(f"changelog.{name}")
        data = table.inspect.data_files()
        states[label][name] = {
            "metadata": table.metadata_location, "data_files": data.num_rows,
            "manifests": table.inspect.manifests().num_rows,
            "bytes": sum(data["file_size_in_bytes"].to_pylist()), "rows": sum(data["record_count"].to_pylist())}
    STATES.write_text(json.dumps(states, indent=2) + "\n")
    print(label, {n: {k: v for k, v in s.items() if k != "metadata"} for n, s in states[label].items()})


def run():
    states = json.loads(STATES.read_text())
    states["before_again"] = states["before"]  # the same files twice, to see how much the numbers move by themselves
    scans = {s: {n: f"iceberg_scan('{t['metadata']}')" for n, t in tables.items()} for s, tables in states.items()}
    # The window sits in the middle of the data, and every state gets the same one.
    middle = connect().execute("SELECT (min(cdc_ts) + (max(cdc_ts) - min(cdc_ts)) / 2)::VARCHAR FROM "
                               + scans["before"]["accounts"]).fetchone()[0]
    queries = {(s, n): q.format(**scans[s], start=middle) for s in scans for n, q in QUERIES.items()}

    times, answers = {k: [] for k in queries}, {}
    rng = random.Random(1)
    for i in range(WARMUPS + RUNS):
        for state, name in rng.sample(list(queries), len(queries)):
            con = connect()
            started = time.perf_counter()
            rows = con.execute(queries[state, name]).fetchall()
            elapsed = (time.perf_counter() - started) * 1000
            con.close()
            if answers.setdefault(name, repr(rows)) != repr(rows):
                raise SystemExit(f"{name} gave two different answers")
            if i >= WARMUPS:
                times[state, name].append(elapsed)

    report = {"runs_per_query": RUNS, "window_start": middle, "states": {}}
    for state in scans:
        mine = {n: times[state, n] for n in QUERIES}
        everything = [t for ts in mine.values() for t in ts]
        report["states"][state] = {
            "p95_ms_all_runs": round(percentile(everything, 0.95), 2),
            "median_ms_all_runs": round(statistics.median(everything), 2),
            "p95_ms": {n: round(percentile(t, 0.95), 2) for n, t in mine.items()},
            "median_ms": {n: round(statistics.median(t), 2) for n, t in mine.items()}}
    print("BENCH " + json.dumps(report))
    report["answers"] = answers
    report["times_ms"] = {s: {n: [round(x, 3) for x in times[s, n]] for n in QUERIES} for s in scans}
    (RESULTS / "times.json").write_text(json.dumps(report) + "\n")


if __name__ == "__main__":
    save(sys.argv[2]) if sys.argv[1] == "save" else run()
