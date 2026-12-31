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
