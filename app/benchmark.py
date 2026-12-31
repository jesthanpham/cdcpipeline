"""Times five fixed DuckDB queries over the Iceberg changelog tables.

  python benchmark.py before    then compact, then    python benchmark.py after

Every run opens a new DuckDB connection, so it pays for reading Iceberg metadata and
opening files each time, like a new query would. Files are in the OS cache (warm).
Queries run in shuffled order, so a slow moment on the laptop doesn't land on one query.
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


def main(label):
    RESULTS.mkdir(parents=True, exist_ok=True)
    catalog = open_catalog()
    tables, files = {}, {}
    for name in ("accounts", "transfers"):
        table = catalog.load_table(f"changelog.{name}")
        tables[name] = f"iceberg_scan('{table.metadata_location}')"
        data = table.inspect.data_files()
        files[name] = {"data_files": data.num_rows, "bytes": sum(data["file_size_in_bytes"].to_pylist()),
                       "rows": sum(data["record_count"].to_pylist())}

    # The window sits in the middle of the data. Pick it once and reuse it, so every label asks the same thing.
    window = RESULTS / "window.txt"
    if label == "before":
        middle = connect().execute(
            f"SELECT (min(cdc_ts) + (max(cdc_ts) - min(cdc_ts)) / 2)::VARCHAR FROM {tables['accounts']}").fetchone()[0]
        window.write_text(middle)
    queries = {n: q.format(**tables, start=window.read_text()) for n, q in QUERIES.items()}

    times = {n: [] for n in queries}
    answers = {}
    rng = random.Random(1)
    for i in range(WARMUPS + RUNS):
        for name in rng.sample(list(queries), len(queries)):
            con = connect()
            started = time.perf_counter()
            rows = con.execute(queries[name]).fetchall()
            elapsed = (time.perf_counter() - started) * 1000
            con.close()
            if answers.setdefault(name, repr(rows)) != repr(rows):
                raise SystemExit(f"{name} gave two different answers")
            if i >= WARMUPS:
                times[name].append(elapsed)

    everything = [t for ts in times.values() for t in ts]
    report = {
        "label": label, "runs_per_query": RUNS, "files": files,
        "p95_ms": {n: round(percentile(t, 0.95), 2) for n, t in times.items()},
        "median_ms": {n: round(statistics.median(t), 2) for n, t in times.items()},
        "p95_ms_all_runs": round(percentile(everything, 0.95), 2),
        "answers": answers,
        "times_ms": {n: [round(x, 3) for x in t] for n, t in times.items()},
    }
    (RESULTS / f"{label}.json").write_text(json.dumps(report) + "\n")
    if label != "before":
        first = json.loads((RESULTS / "before.json").read_text())
        if first["answers"] != answers:
            raise SystemExit("the answers changed since the 'before' run")
    print(json.dumps({k: v for k, v in report.items() if k not in ("times_ms", "answers")}, indent=2))


if __name__ == "__main__":
    main(sys.argv[1])
