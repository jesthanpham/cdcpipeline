# Notes

Plain-words notes on each part, with one interview question each.

## Step 1: changes flowing

**New words**

- **CDC (change data capture):** reading a database's own change log so every insert, update and delete can be copied somewhere else.
- **WAL (write-ahead log):** Postgres's change log. Postgres writes every change here before it touches the table, so it can recover from a crash.
- **LSN (log sequence number):** a position in the WAL. Bigger means later.
- **Replication slot:** a bookmark Postgres keeps for a WAL reader. Postgres won't throw away WAL the reader hasn't confirmed yet.
- **Topic / offset:** Redpanda keeps messages in named lists (topics). An offset is a message's number in its list.

**What it does.** `load.py` makes payments. Each one is a single transaction: insert a transfer, then update both accounts. Debezium reads those changes from the WAL and puts one message per change into Redpanda, one topic per table.

**Why it's built this way**

- Reading the WAL catches everything, including deletes, and adds no triggers or extra queries to the tables.
- Each topic has one partition, so changes to a table stay in order.
- Each message carries its own column types (JSON with schema). That makes messages bigger, but there is no schema registry to run, and the consumer can spot a schema change from the message itself.
- `accounts.version` goes up by 1 on each update. That lets the check notice a lost update in the middle of a row's history, not just a wrong final value.
- The load waits until Debezium is streaming. Changes made before that would arrive as one starting copy with no history.

**Interview question: why not just query for rows where `updated_at` changed?**
Polling misses deletes, misses any update that gets overwritten between two polls, and depends on every writer setting `updated_at`. The WAL has every committed change in order. The cost is running Debezium, and watching the replication slot: if Debezium stays down, Postgres keeps old WAL until the disk fills.

**Try it yourself**

```bash
docker compose up -d
docker compose exec redpanda rpk topic consume cdc.public.transfers -n 1 -f '%v\n'
docker compose exec postgres psql -U app -d payments -c 'select count(*) from transfers'
```

## Step 2: naive consumer and the check

**New words**

- **Iceberg:** a table format. The data sits in plain Parquet files, plus a list of which files make up the table.
- **Snapshot:** one version of that list. Every commit makes a new one.
- **Catalog:** the small record of which metadata file is current for each table. Here it is a separate database in the same Postgres server. A commit swaps that one pointer, so readers see all of a commit or none of it.
- **Changelog table:** one row per change, not one row per account. You can rebuild the current state from it.
- **Reconcile:** compare the copy with the original, row by row.

**What it does.** `consumer.py` collects changes for 5 seconds, then appends them to Iceberg. There is one changelog table per source table (`changelog.accounts`, `changelog.transfers`), because the two have different columns. `spark/reconcile.py` then reads Postgres and Iceberg itself and compares them.

**Why it's built this way**

- A change is identified by its LSN, transaction id, operation and row id. If that combination appears twice, the change was written twice.
- Current `accounts` is rebuilt by taking the newest change per id and dropping ids whose newest change is a delete.
- The end state alone can't show a lost update in the middle, so the job also checks that every `version` from 1 up is there.
- The check pauses the load first. Comparing two moving targets would report differences that aren't real.
- The checker is tested too. `scripts/test_judge.py` damages Iceberg in four known ways and the job finds exactly those four.

**Interview question: how do you know your check would catch a problem?**
I broke the copy on purpose. I removed a transfer, removed one update from the middle of an account's history, copied a row, and added a transfer that never existed. The job reported exactly one of each. A check that has only ever passed proves nothing.

**Try it yourself**

```bash
python3 scripts/check.py        # pauses the load, compares, starts the load again
python3 scripts/test_judge.py   # wipes the project's data, takes about 2 minutes
```

## Step 3: breaking the naive version

**What it does.** `scripts/kill_test.py` kills the consumer with a real `kill -9` at an exact point, restarts it, and has the Spark job judge. The consumer prints a line and freezes when it reaches the point (`kill_points.py`, off by default), so the kill always lands in the right place. The load keeps writing the whole time.

**What happened** (`results/kills_naive.jsonl`, 20 kills):

| Killed | Kills | Duplicate rows | Missing |
|---|---|---|---|
| in the middle of writing a data file | 5 | 0 | 0 |
| right after the Iceberg commit | 5 | 1,656 | 0 |
| schema change in progress, before the commit | 5 | 0 | 0 |
| right after a commit that carried a schema change | 5 | 1,305 | 0 |

**Why only two of the four make duplicates.** Before the commit, nothing has been saved in either place, so redoing the batch is correct. The half-written file stays on disk, but no snapshot lists it, so no reader sees it. After the commit, Iceberg has the batch but Redpanda still has the old position. On restart the consumer reads the same batch and writes it again.

**Interview question: why not save the position first, then write?**
That turns duplicates into lost rows. If it dies in between, the position says "done" for a batch that was never written, and nobody goes back for it. Duplicates can at least be found and removed. With two separate saves you only get to choose which way it fails.

**Try it yourself**

```bash
python3 scripts/kill_test.py --mode naive --rounds 1 --out results/my_naive.jsonl   # wipes the project's data, about 3 minutes
```

## Step 4: exactly-once

**New word: exactly-once.** Every change ends up in the table one time, even if the consumer crashes and has to redo work. It doesn't mean the work is only done once. It means redoing it leaves no trace.

**What it does.** Every Iceberg commit makes a snapshot, and a snapshot can carry small notes called properties. The consumer writes the next Redpanda offset there, in the same commit as the data. On restart it reads the position from the Iceberg table and never asks Redpanda (`position.py`, `consumer.py`).

**Why it works.** A commit is one pointer swap in the catalog. Before the swap, neither the data nor the new position exists. After it, both do. There is no moment in between to die in.

**Result** (`results/kills_exactly_once.jsonl`): 80 kills, 20 at each of four points, with a full Spark check after every one. 0 duplicates, 0 missing.

**Three traps I had to handle**

1. **Compaction hides the position.** Spark's compaction makes a new snapshot with no position in it. If the consumer only looked at the newest snapshot, it would think it had to start over. So it walks back until it finds one.
2. **PyIceberg retries by itself.** If a commit loses a race, PyIceberg 0.12 quietly tries again on top of the newer table. For a consumer that could append a batch somebody else already wrote. Retries are turned off (`commit.retry.num-retries=0`). On a lost race the consumer looks at the table again and then decides.
3. **Expiring snapshots can delete the position.** Cleaning up old snapshots is normal upkeep, but if the only ones left are from compaction, the position is gone. The consumer then refuses to start instead of guessing.

**Interview question: Kafka has transactions. Why not use those?**
Kafka transactions tie together writes to Kafka topics and offsets stored in Kafka. The Iceberg table is outside that, so a Kafka transaction can't cover it. The fix is to keep the position in the same place as the data, so one commit covers both. It is the same idea as storing the offset in the same database transaction as the rows.

**Try it yourself**

```bash
docker compose run --rm tools python -m pytest -q tests                                  # seconds
python3 scripts/kill_test.py --mode exactly_once --rounds 1 --out results/my_kills.jsonl  # wipes the project's data, about 3 minutes
```

## Step 5: schema changes

**What it does.** Each Debezium message lists its columns and types. The consumer compares them with the Iceberg table and works out what is missing. Then it adds or widens columns in the same commit as the first rows that need it (`schema_changes` in `changes.py`).

**Result** (`results/schema_change.json`): added `memo` and widened `amount_cents` from int to bigint while everything ran. Same consumer process the whole time, every old data file untouched, and values too big for an int arrived correctly. In step 4, 40 of the 80 kills landed on schema changes.

**Why it's built this way**

- Iceberg tracks columns by a number, not by name or position. Old files simply lack the new column's number, so it reads as null. Old int values are read as bigint. That's why nothing gets rewritten.
- **Seeing the same schema change twice is harmless.** The consumer doesn't replay "add this column" as a command. It compares the table with the message, and the second time there is nothing left to do. The naive run shows it for real: 5 kills came right after a schema change was saved, so the same change was read again each time.
- Only safe widenings are accepted (int to bigint, float to double). Anything else stops the consumer with an error.

**What it won't catch:** `ADD COLUMN ... DEFAULT 'x'`. Postgres fills in old rows without logging a change for each one, so CDC never sees those values. The reconcile job would report the difference. The fix is to re-copy the table (a new snapshot).

**Interview question: what if the consumer dies during a schema change?**
The new column, the rows and the position are one commit. If it dies before the commit, the table still has the old schema and the old position, so it redoes everything. If it dies after, everything is saved and it moves on.

**Try it yourself** (once per fresh database)

```bash
python3 scripts/schema_test.py
```

## Step 6: compaction and the benchmark

**New words**

- **Compaction:** merging many small files into a few big ones. The rows stay the same.
- **p95:** the time that 95 out of 100 runs were at or under. It shows the slow runs, which an average hides.

**What it does.** The consumer commits every 5 seconds, so small files pile up. `spark/compact.py` merges them with Iceberg's `rewrite_data_files`. `app/benchmark.py` times five DuckDB queries, 100 runs each, before and after.

**Result** (`results/compaction.json`, `results/benchmark/`), after 60 minutes at normal settings: 1,344 files became 2. Overall p95 went from 163.7 ms to 28.3 ms. The check matched before and after.

**Why it's built this way**

- Small files are slow because each one has to be found, opened and have its footer read before any rows come out. With 672 files of a few hundred rows, that work costs more than the reading.
- The "before" benchmark runs twice. The two runs were 163.7 and 160.9 ms, so the numbers move by about 2% on their own. The 82% drop is far bigger than that.
- The consumer and load are stopped while timing, so nothing else changes the tables or uses the CPU.
- The benchmark also compares answers. A faster query with a different answer would be a bug.
- PyIceberg 0.12.0 has no compaction that I could find in its docs or source, only snapshot expiry. So Spark isn't just there for show.

**Interview question: why not avoid small files by committing less often?**
You can, and it's a trade. A commit every 5 minutes makes far fewer files, but the copy is up to 5 minutes behind and a crash means redoing more. Committing often and compacting on a schedule keeps the copy fresh and the queries fast. The cost is that data gets written twice, and compaction has to run safely next to the consumer.

**Try it yourself**

```bash
python3 scripts/benchmark.py --minutes 5   # wipes the project's data and overwrites results/compaction.json and results/benchmark
git checkout results                       # puts the 60-minute results back
```

## Step 7: README

**What it does.** Puts the numbers in one place, with the command behind each one and a list of what they don't prove.

**Interview question: what's the weakest part of this project?**
Exactly-once only covers the step from Redpanda to Iceberg. If Debezium crashes at the wrong moment, it can send the same change twice, and the consumer would treat the second as new. Every row already carries its LSN, transaction id, operation and row id, so the next step would be to skip changes already seen. I didn't build or test that, so I don't claim it.
