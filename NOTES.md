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
- Rows are also counted by id alone. A change stored twice under a different LSN has a different identity, so the first rule misses it.
- Postgres keeps no old balances, so the job can't look them up. Instead it checks that every step in a balance equals the transfers made in the same transaction.
- The checker is tested too. `scripts/test_judge.py` damages Iceberg in ten ways, one at a time, and the job must name each one.

**Interview question: how do you know your check would catch a problem?**
I broke the copy on purpose, ten different ways: lost rows, copied rows, wrong old balances, wrong operations. The job caught each one. My first version only tested four, and an audit showed it missed a transfer stored twice with a different LSN. So I made the check stricter and ran every test again. A check that has only ever passed proves nothing.

**Try it yourself**

```bash
python3 scripts/check.py        # pauses the load, compares, starts the load again
python3 scripts/test_judge.py   # wipes the project's data, takes about 5 minutes
```

## Step 3: breaking the naive version

**What it does.** `scripts/kill_test.py` kills the consumer with a real `kill -9` at an exact point, restarts it, and has the Spark job judge. The consumer prints a line and freezes when it reaches the point (`kill_points.py`, off by default), so the kill always lands in the right place. The load keeps writing the whole time.

**What happened** (`results/kills_naive.jsonl`, 20 kills):

| Killed | Kills | Duplicate rows | Missing |
|---|---|---|---|
| in the middle of writing a data file | 5 | 0 | 0 |
| right after the Iceberg commit | 5 | 1,982 | 0 |
| schema change in progress, before the commit | 5 | 0 | 0 |
| right after a commit that carried a schema change | 5 | 1,293 | 0 |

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
2. **PyIceberg retries by itself.** If a commit loses a race, PyIceberg 0.12 quietly tries again on top of the newer table. For a consumer that could append a batch somebody else already wrote. Retries are turned off (`commit.retry.num-retries=0`). On a lost race the consumer looks at the table again and then decides. The catch: that setting belongs to the table, so it also stopped Spark's compaction from retrying, and compaction crashed twice in my test runs when the consumer committed first. The Spark jobs now try again themselves (`spark/retry.py`), and `scripts/race_test.py` forces lost races on both sides to prove it. That's safe for them, because they only reorganise files.
3. **Expiring snapshots can delete the position.** Cleaning up old snapshots is normal upkeep, but if the only ones left are from compaction, the position is gone. The consumer then refuses to start instead of guessing. `spark/maintain.py` keeps the snapshot with the position and everything after it. Keeping just that one and the newest isn't enough, because it breaks the path the consumer walks back along.

**Interview question: Kafka has transactions. Why not use those?**
Kafka transactions tie together writes to Kafka topics and offsets stored in Kafka. The Iceberg table is outside that, so a Kafka transaction can't cover it. The fix is to keep the position in the same place as the data, so one commit covers both. It is the same idea as storing the offset in the same database transaction as the rows.

**Try it yourself**

```bash
docker compose run --rm tools python -m pytest -q tests                                  # seconds
python3 scripts/kill_test.py --mode exactly_once --rounds 1 --out results/my_kills.jsonl  # wipes the project's data, about 3 minutes
```

## When Debezium sends things twice

**What it does.** Debezium saves its place about once a minute. If it dies, it starts from the last save and sends up to a minute of changes again, as new messages with new offsets. The position can't help with that. So before writing, the consumer looks up the batch in Iceberg and drops changes whose LSN, transaction, operation and row id are already there (`without_repeats` in `consumer.py`).

**Result** (`results/debezium_kills.json`): 3 kills, 12,008 changes sent again and skipped, and the check matched each time.

**What it won't catch:** if Debezium dies before its first save, or loses its slot, it copies every row again from scratch. Those get new LSNs, so they look new. The check reports it, and the fix is to rebuild the tables.

**Interview question: why not skip everything at or below the highest LSN you've saved?**
It would lose data. Changes arrive in the order transactions commit, but an LSN is given when the row is written. A transaction that starts early and commits late shows up after rows with higher LSNs, and that rule would throw it away. Matching the exact change is slower but doesn't guess.

**Try it yourself**

```bash
python3 scripts/debezium_kill_test.py   # wipes the project's data, about 9 minutes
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

**What it does.** The consumer commits every 5 seconds, so small files pile up. `spark/compact.py` merges them with Iceberg's `rewrite_data_files`. `app/benchmark.py` times five DuckDB queries, 100 runs each, in each state.

**Result** (`results/compaction.json`, `results/benchmark/`), after 60 minutes at normal settings: 1,328 files became 2. Overall p95 went from 64.3 ms to 24.0 ms, 63% lower. The check matched before and after.

**Where the gain comes from.** Iceberg keeps lists of data files, called manifests. A query reads every list first, to plan which files it needs. I timed three states:

| | Data files | Manifests per table | p95 | Median |
|---|---|---|---|---|
| Before (second run) | 1,328 | 70 | 64.3 ms | 46.1 ms |
| Only the manifests merged | 1,328 | 1 | 36.1 ms | 25.4 ms |
| Data files merged too | 2 | 2 | 24.0 ms | 8.0 ms |

So merging the lists gave about 70% of the p95 gain and 54% of the median gain. Opening fewer data files gave the rest.

**Why it was 82% before.** PyIceberg doesn't merge manifests while writing unless you turn it on, so the first benchmark started from one list per commit. That made "before" slow and compaction look better. The consumer now merges them as it writes, and the honest number is 63%.

**Why it's built this way**

- The "before" state is timed twice. The two runs were 67.1 and 64.3 ms, so the numbers move by about 4% on their own. I use the lower one, which makes the gain look smaller.
- The consumer and load are stopped while timing, so nothing else changes the tables or uses the CPU.
- The benchmark also compares answers. A faster query with a different answer would be a bug.
- PyIceberg 0.12.0 has no compaction that I could find in its docs or source, only snapshot expiry. So Spark isn't just there for show.

**Interview question: what did compaction actually speed up?**
Mostly planning, not reading. About 70% of the p95 gain came from having fewer manifests to read, before any data was touched. That matters because you can get much of it for free by merging manifests while writing.

**Another one: why not avoid small files by committing less often?**
You can, and it's a trade. A commit every 5 minutes makes far fewer files, but the copy is up to 5 minutes behind and a crash means redoing more. Committing often and compacting on a schedule keeps the copy fresh and the queries fast. The cost is that data gets written twice, and compaction has to run safely next to the consumer.

**Try it yourself**

```bash
python3 scripts/benchmark.py --minutes 5   # wipes the project's data and overwrites results/compaction.json and results/benchmark
git checkout results                       # puts the 60-minute results back
```

## Step 7: README

**What it does.** Puts the numbers in one place, with the command behind each one and a list of what they don't prove.

**Interview question: what's the weakest part of this project?**
Exactly-once only covers the step from Redpanda to Iceberg. Ordinary resends from Debezium are skipped, but if it has to take a new snapshot, every row arrives again looking new. The check catches that but nothing repairs it. The two tables also commit separately, so a reader can briefly see a transfer without its balance change.
