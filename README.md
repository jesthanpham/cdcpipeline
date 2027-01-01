# cdcpipeline

Copies every change from a live Postgres database into Iceberg tables as it happens, then proves the copy is exactly right, even after the copier is killed with `kill -9`.

| | Result |
|---|---|
| Consumer kills, with a full check after each one | 80, at 4 different points |
| Missing or duplicate rows after those kills (Redpanda to Iceberg) | 0 |
| Duplicate rows from the simple version, 20 kills | 3,275 |
| Data files, before and after compaction | 1,328 → 2 |
| p95 query time (warm cache), before and after compaction | 64 ms → 24 ms (63% lower) |

p95 means 95 out of 100 runs were at least this fast. Everything ran on one Mac. [What this doesn't prove](#what-this-doesnt-prove) is worth reading.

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

This makes the step **from Redpanda to Iceberg** exactly-once. It is not a promise about the whole path from Postgres. See [when Debezium crashes](#when-debezium-crashes).

## Kill results

The consumer is killed with SIGKILL at an exact point, while the load keeps writing. Then it restarts, catches up, and a Spark job compares Postgres with Iceberg.

| Killed | Simple version: kills | duplicate rows | Fixed version: kills | duplicate rows | missing rows, both |
|---|---|---|---|---|---|
| in the middle of writing a data file | 5 | 0 | 20 | 0 | 0 |
| after the Iceberg commit, before Redpanda is told | 5 | **1,982** | 20 | 0 | 0 |
| during a schema change, before its commit | 5 | 0 | 20 | 0 | 0 |
| right after committing a schema change | 5 | **1,293** | 20 | 0 | 0 |

The simple version saves its position in Redpanda after writing to Iceberg. A kill before the commit does no harm, because nothing was saved. A kill after it means the same batch gets written twice.

By the end of the 80 kills the fixed version held 56,091 transfers and 112,470 account changes, all matching. Another 5 kills right after a live compaction and cleanup also matched.

**Who decides it's correct?** `spark/reconcile.py`, which reads both sides itself. It looks for rows that are missing, never existed in Postgres, have wrong values, or appear twice, whatever their LSN. It rebuilds `accounts` from the changelog and compares it with Postgres. Postgres only knows today's balance, so old balances are checked another way: each change in balance must equal the transfers made in the same transaction.

The checker is tested too. `scripts/test_judge.py` plants ten faults, one at a time, and it catches all ten (`results/judge.json`). An earlier version of the check missed some of these, including a transfer stored twice with a different LSN. An audit found that, and the results here are all from the stricter check.

## When Debezium crashes

Debezium saves its place about once a minute. What happens depends on when it dies:

- **After its first save:** it sends some changes again. The consumer skips a change if that exact one (LSN, transaction, operation and row id) is already in Iceberg. I killed Debezium 3 times this way. It sent 12,008 changes again, all of them were skipped, and the check matched each time.
- **Before its first save, or if it loses its replication slot:** it starts over with a fresh copy of every row, called a snapshot. Those rows have new LSNs, so the consumer can't tell they are repeats. The copy ends up with rows stored twice, and can miss changes that happened in between. **This is not handled.** The check fails and says so. The fix is to rebuild the Iceberg tables.

Why not just skip everything with an LSN lower than the highest one saved? Because changes arrive in the order transactions commit. One that starts early and commits late brings lower LSNs than rows already saved, and that rule would throw it away. The test keeps a slow transaction open to cover this.

The 80 kills above also fail if the consumer skips anything at all. Otherwise this rule could hide a broken saved position.

## Schema changes

While everything ran, I added a column (`memo`) and widened another (`amount_cents`, int to bigint). The same consumer process kept going, no old data file was rewritten, and the check matched. Seeing the same schema change twice does nothing the second time. That matters, because after a kill the consumer does see it again.

## Compaction results

The small files are real and come from this design: the consumer commits **every 5 seconds**, and each commit writes at least one new file per table. After 60 minutes at 50 transfers per second:

| | Before | After |
|---|---|---|
| Files in `changelog.transfers` (180,125 rows) | 664 (7.6 MB) | 1 (3.3 MB) |
| Files in `changelog.accounts` (360,989 rows) | 664 (11.8 MB) | 1 (7.1 MB) |

Two things change here, so I timed them one at a time. A **manifest** is a list of data files, and a query has to read those lists before it reads any data. "Lists merged" has the same 1,328 data files, with the lists combined into one per table.

p95 time for five DuckDB queries, 100 runs each, warm cache:

| Query | Before | Before, run again | Lists merged | Compacted |
|---|---|---|---|---|
| Transfers per minute | 70 ms | 64 ms | 41 ms | 27 ms |
| Top 10 senders | 64 ms | 62 ms | 36 ms | 9 ms |
| 10 biggest balances now | 69 ms | 66 ms | 34 ms | 23 ms |
| One account's history | 69 ms | 63 ms | 38 ms | 9 ms |
| Changes in a 5 minute window | 41 ms | 51 ms | 22 ms | 10 ms |
| **All 500 runs together** | **67.1 ms** | **64.3 ms** | **36.1 ms** | **24.0 ms** |

"Before, run again" shows how much the numbers move with nothing changed. The drop is 64% against the first run and 63% against the second, so I quote 63%. About 70% of that came from merging the lists, and the rest from merging the data files. The queries gave the same answers every time.

**An earlier version of this page said 82%** (164 ms to 28 ms). That was true, but the "before" was slower than it needed to be: PyIceberg doesn't merge those lists unless you ask, and I hadn't. Now the consumer merges them as it writes, which leaves 70 per table instead of one per commit. So the starting point is faster, and compaction has less left to fix. The old results are in `results/benchmark_merging_off`. To run it that way, set `MERGE_MANIFESTS=false` in `.env`.

A longer commit interval would make fewer files and a smaller gain, but the copy would run further behind.

**Why Spark for this?** PyIceberg 0.12.0 can expire old snapshots, but I found no compaction in its docs or source. Spark has it built in (`rewrite_data_files`, used here with default settings).

**Cleanup.** Compaction leaves the old files behind for old snapshots. `spark/maintain.py` forgets old snapshots, then deletes files no table uses and that are more than 3 days old. It can run while the consumer writes.

## Run it

You need Docker with about 8 GB of memory, and Python 3 for the scripts (no packages). The first build downloads a few GB.

```bash
docker compose up -d
python3 scripts/check.py
```

The check pauses the load, compares, starts it again, and prints `MATCH`.

To get the numbers above again (each command except the schema, live compaction and race tests **wipes this project's data first**):

```bash
python3 scripts/kill_test.py --mode naive --rounds 5            # about 12 minutes
python3 scripts/kill_test.py --mode exactly_once --rounds 20    # about 45 minutes
python3 scripts/schema_test.py                                  # a few minutes, once per fresh database
python3 scripts/compact_live_test.py                            # about 7 minutes, compacts and cleans up during writes, then kills
python3 scripts/race_test.py                                    # a few minutes, forces two programs to commit at once
python3 scripts/debezium_kill_test.py                           # about 9 minutes
python3 scripts/test_judge.py                                   # about 5 minutes, does the checker catch damage?
python3 scripts/benchmark.py --minutes 60                       # about 65 minutes
```

Unit tests: `docker compose run --rm tools python -m pytest -q tests`. Compact and clean up by hand: `docker compose run --rm spark /jobs/compact.py`, then `/jobs/maintain.py`.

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

Pinned in `.env`, `app/requirements.txt` and the Dockerfiles. Every number here comes from these versions running together on a Mac with an M4 and 16 GB (Docker had 10 cores and 8 GB).

## What this doesn't prove

- **It isn't exactly-once from end to end.** Only Redpanda to Iceberg is. A new Debezium snapshot stores rows twice. I never tested a Redpanda crash.
- **The two tables commit separately.** Someone reading in between can see a transfer before the account balances it changed, or the other way round.
- **`TRUNCATE` is ignored.** Debezium leaves it out by default, so Iceberg keeps the rows. The check would report them as never in Postgres.
- **Not every column type works.** Supported: `boolean`, `smallint`, `integer`, `bigint`, `real`, `double precision`, `text`, `varchar` and `timestamptz`. Anything else, including `numeric`, `date` and `timestamp`, stops the consumer with an error instead of guessing. Money here is whole cents in a `bigint`.
- **It's small.** One Mac, about 150 changes a second, one consumer, one partition per topic. It says nothing about large scale.
- **The query times are from a warm cache.** Files were already in memory and on a local disk. On cloud storage the numbers would be different.
- **Snapshot cleanup needs care.** The position lives in a snapshot, and the consumer walks back to find it. `spark/maintain.py` keeps that snapshot and everything after it. Another cleanup tool might not, and then the consumer refuses to start rather than guess.
- **Cleanup isn't scheduled.** Compaction and cleanup run when you start them.
- **A column added with a default value isn't fully copied.** Postgres fills in old rows without logging each one, so CDC never sees it. The check would report the difference.
- **Gaps in the check:** Postgres keeps no history, so a wrong old `owner` or `updated_at`, or a wrong `cdc_ts`, would go unnoticed. So would an account that was opened and closed without a single transfer, if both changes were lost.
- **Lost commit races are rare, so I had to force them.** When two programs commit to a table at once, one loses and has to try again. In the forced test the consumer and Spark each lost one race. Spark also lost two by itself in the live compaction test. All recovered and the check matched.

Notes on each part, with interview questions, are in [NOTES.md](NOTES.md).
