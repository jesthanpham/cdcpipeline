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
