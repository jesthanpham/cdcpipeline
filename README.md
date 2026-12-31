# cdcpipeline

Copies every change from a live Postgres database into Iceberg tables as it happens, then proves the copy is exactly right, even after the copier is killed with `kill -9`.

| | Result |
|---|---|
| Consumer kills, with a full check after each one | 80, at 4 different points |
| Missing or duplicate rows after those kills | 0 |
| Duplicate rows from the simple version, 20 kills | 2,961 |
| Data files, before and after compaction | 1,344 → 2 |
| p95 query time, before and after compaction | 164 ms → 28 ms (82% lower or better) |

p95 means 95 out of 100 runs were at least this fast. Everything ran on one laptop. [What this doesn't prove](#what-this-doesnt-prove) is worth reading.

## The problem

A company runs its app on Postgres, but wants to run big reports somewhere else so they don't slow the app down. So it needs a second copy that stays up to date.

Copying is easy until something crashes. The copier has to save two things: the data, and its place in the stream ("I've done everything up to here"). If those are saved separately, a crash between them leaves the copy wrong. Nobody notices until a total is off.

This project saves both in one step, so there is no "between".

## How it works

```
 Postgres          Debezium            Redpanda            consumer.py          Iceberg
 accounts    WAL   reads the    JSON   keeps changes       appends a batch      changelog.accounts
 transfers ──────▶ change log ───────▶ in order    ──────▶ every 5 seconds ───▶ changelog.transfers
     │                                                          ▲                  │   │   │
     │                                                          └── on restart: ───┘   │   │
     │                                                          "where was I?"         │   │
     │                                                                                 │   │
     └───────────────▶ Spark reconcile: compares every row ◀───────────────────────────┘   │
                       Spark compact: merges small files ◀─────────────────────────────────┘
```

- **CDC (change data capture):** reading a database's own change log, so every insert, update and delete can be copied elsewhere. Debezium does this here.
- **WAL (write-ahead log):** that change log. Postgres writes each change there before touching the table.
- **Redpanda:** a message queue that speaks the Kafka protocol. It holds changes until the consumer reads them.
- **Iceberg:** a table format. Data sits in Parquet files, plus a list of which files make up the table. Each commit makes a new list, called a snapshot.
- **Compaction:** merging many small files into a few big ones, so queries open fewer files.

The Iceberg tables are changelogs: one row per change, with the operation, the new values and the WAL position (LSN). Current `accounts` can be rebuilt from its changelog, and the check does that.

**The trick.** Each Iceberg snapshot can carry small notes. The consumer writes its next Redpanda position there, in the same commit as the data. A commit either happens or it doesn't, so the data and the position can't disagree. On restart the consumer asks Iceberg where it was, never Redpanda.

## Kill results

The consumer is killed with SIGKILL at an exact point, while the load keeps writing. Then it restarts, catches up, and a Spark job compares Postgres with Iceberg.

| Killed | Simple version: kills | duplicate rows | Fixed version: kills | duplicate rows | missing rows, both |
|---|---|---|---|---|---|
| in the middle of writing a data file | 5 | 0 | 20 | 0 | 0 |
| after the Iceberg commit, before Redpanda is told | 5 | **1,656** | 20 | 0 | 0 |
| during a schema change, before its commit | 5 | 0 | 20 | 0 | 0 |
| right after committing a schema change | 5 | **1,305** | 20 | 0 | 0 |

The simple version saves its position in Redpanda after writing to Iceberg. A kill before the commit does no harm, because nothing was saved. A kill after it means the same batch gets written twice.

By the end of the 80 kills the fixed version held 56,055 transfers and 112,398 account changes, all matching. Another 5 kills right after a live compaction also matched.

**Who decides it's correct?** `spark/reconcile.py`, which reads both sides itself. It looks for rows that are missing, never existed in Postgres, have wrong values, or appear twice. It rebuilds `accounts` from the changelog, and checks that no update in the middle of a row's history was lost. I also damaged the copy in four known ways and it reported exactly those four (`results/judge.json`).

## Schema changes

While everything ran, I added a column (`memo`) and widened another (`amount_cents`, int to bigint). The same consumer process kept going, no old data file was rewritten, and the check matched. Seeing the same schema change twice does nothing the second time. That matters, because after a kill the consumer does see it again.

## Compaction results

The small files are real and come from this design: the consumer commits **every 5 seconds**, and each commit writes at least one new file per table. That was the normal setting, not something turned down to make compaction look good. After 60 minutes at 50 transfers per second:

| | Before | After |
|---|---|---|
| Files in `changelog.transfers` (180,302 rows) | 672 (7.6 MB) | 1 (3.3 MB) |
| Files in `changelog.accounts` (361,343 rows) | 672 (11.9 MB) | 1 (7.2 MB) |

p95 time for five DuckDB queries, 100 runs each:

| Query | Before | Before, run again | After |
|---|---|---|---|
| Transfers per minute | 162 ms | 160 ms | 29 ms |
| Top 10 senders | 164 ms | 159 ms | 12 ms |
| 10 biggest balances now | 162 ms | 161 ms | 23 ms |
| One account's history | 166 ms | 161 ms | 22 ms |
| Changes in a 5 minute window | 143 ms | 157 ms | 16 ms |
| **All 500 runs together** | **163.7 ms** | **160.9 ms** | **28.3 ms** |

"Before, run again" shows how much the numbers move with nothing changed. The drop is 82.7% against the first run and 82.4% against the second, so I quote 82%. The queries gave the same answers before and after.

A longer commit interval would make fewer files and a smaller gain, but the copy would run further behind.

**Why Spark for this?** PyIceberg 0.12.0 can expire old snapshots, but I found no compaction in its docs or source. Spark has it built in (`rewrite_data_files`, used here with default settings).

## Run it

You need Docker with about 8 GB of memory, and Python 3 for the scripts (no packages). The first build downloads a few GB.

```bash
docker compose up -d
python3 scripts/check.py
```

The check pauses the load, compares, starts it again, and prints `MATCH`.

To get the numbers above again (each command except the third **wipes this project's data first**):

```bash
python3 scripts/kill_test.py --mode naive --rounds 5            # about 12 minutes
python3 scripts/kill_test.py --mode exactly_once --rounds 20    # about 45 minutes
python3 scripts/schema_test.py                                  # a few minutes, once per fresh database
python3 scripts/benchmark.py --minutes 60                       # about 65 minutes
```

Also there: `scripts/test_judge.py` (does the checker catch damage?), `scripts/compact_live_test.py` (compact while the consumer writes, then kill it), and unit tests with `docker compose run --rm tools python -m pytest -q tests`.

Raw results are in [`results/`](results). Running a script again overwrites them. The load is seeded, but timing varies, so row counts and milliseconds will differ a bit. Zero should stay zero.

Stop it with `docker compose stop`. `docker compose down -v` also deletes the data. If you leave it running, files keep piling up.

## Versions

| | Version | Why |
|---|---|---|
| Postgres | 17.12 | Debezium 3.8 is tested with 15 to 19 |
| Debezium | 3.8.0.Final | |
| Redpanda | v26.2.8 | speaks the Kafka protocol Debezium needs |
| Iceberg | 1.12.0 | |
| Spark | 4.1.4 (Scala 2.13, Java 17) | newest Spark line Iceberg 1.12.0 has a build for |
| PyIceberg | 0.12.0 | with pyarrow 27.0.0 |
| DuckDB | 2.0.1 | |
| Python | 3.12 | |

Pinned in `.env`, `app/requirements.txt` and the Dockerfiles. Every number here comes from these versions running together on a MacBook with an M4 and 16 GB (Docker had 10 cores and 8 GB).

## What this doesn't prove

- **Only the consumer was killed.** If Debezium or Redpanda crashes, Debezium can send a change twice under a new Redpanda position. The consumer would write it twice. The check would report it, but nothing here prevents it.
- **It's small.** One laptop, about 150 changes a second, one consumer, one partition per topic. It says nothing about large scale.
- **The query times are from a warm laptop.** Files were already in memory and on a local disk. On cloud storage the numbers would be different.
- **Snapshot cleanup needs care.** The position lives in snapshots. If cleanup leaves only compaction snapshots, the position is gone, and the consumer refuses to start rather than guess.
- **A column added with a default value isn't fully copied.** Postgres fills in old rows without logging each one, so CDC never sees it. The check would report the difference.
- **One gap in the check:** an account created and deleted without either change reaching Iceberg would go unnoticed.
- **The consumer losing a commit race to compaction** never happened in the live tests. That path is only covered by unit tests.

Notes on each part, with interview questions, are in [NOTES.md](NOTES.md).
