"""Reads changes from Redpanda and appends them to Iceberg changelog tables.

One changelog table per source table, one row per change. This is the NAIVE
version: write the batch to Iceberg, then tell Redpanda how far we got. Dying
between those two steps means the batch is written again on restart.
"""
import os
import signal
import time
from collections import defaultdict

from confluent_kafka import Consumer, KafkaException, TopicPartition
from pyiceberg.exceptions import NoSuchTableError

import kill_points
from changes import Change, new_table_schema, parse, schema_changes, table_columns, to_arrow
from lake import NAMESPACE, open_catalog

TOPICS = {"cdc.public.accounts": "accounts", "cdc.public.transfers": "transfers"}
COMMIT_INTERVAL = float(os.environ.get("COMMIT_INTERVAL_SECONDS", "5"))
MAX_BATCH = 20_000  # only matters when catching up; keeps memory bounded

running = True


def stop(*_):
    global running
    running = False


def write_batch(catalog, name: str, batch: list[Change]) -> None:
    identifier = f"{NAMESPACE}.{name}"
    try:
        table = catalog.load_table(identifier)
    except NoSuchTableError:
        table = catalog.create_table(identifier, new_table_schema(batch), properties={"format-version": "2"})

    changed = schema_changes(table_columns(table.schema()), batch)
    # Schema change and data go in as one commit.
    with table.transaction() as tx:
        if changed:
            existing = set(table.schema().column_names)
            with tx.update_schema() as update:
                for column, column_type in changed.items():
                    if column in existing:
                        update.update_column(column, column_type)
                    else:
                        update.add_column(column, column_type)
        tx.append(to_arrow(tx.table_metadata.schema(), batch))
        if changed:
            print(f"{name}: schema change {({c: str(t) for c, t in changed.items()})}", flush=True)
            kill_points.reached("schema_change", name)
    # ---- the Iceberg commit has happened; Redpanda does not know yet ----
    if changed:
        kill_points.reached("schema_after_commit", name)
    kill_points.reached("after_commit", name)


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    catalog = open_catalog(**kill_points.catalog_options())
    catalog.create_namespace_if_not_exists(NAMESPACE)

    kafka = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA", "redpanda:9092"),
        "group.id": "iceberg-writer",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
        "queued.max.messages.kbytes": 32768,
    })
    starts = [
        TopicPartition(tp.topic, tp.partition, tp.offset if tp.offset >= 0 else 0)
        for tp in kafka.committed([TopicPartition(t, 0) for t in TOPICS], timeout=30)
    ]
    kafka.assign(starts)
    print("naive consumer starting at", {tp.topic: tp.offset for tp in starts}, flush=True)

    while running:
        batches: dict[str, list[Change]] = defaultdict(list)
        deadline = time.monotonic() + COMMIT_INTERVAL
        while running and time.monotonic() < deadline and sum(map(len, batches.values())) < MAX_BATCH:
            for message in kafka.consume(500, timeout=0.2):
                if message.error():
                    raise KafkaException(message.error())
                batches[message.topic()].append(parse(message.value(), message.partition(), message.offset()))
        for topic, batch in batches.items():
            write_batch(catalog, TOPICS[topic], batch)
            kafka.commit(offsets=[TopicPartition(topic, 0, batch[-1].offset + 1)], asynchronous=False)
            print(f"{TOPICS[topic]}: wrote {len(batch)} changes, offsets {batch[0].offset}-{batch[-1].offset}", flush=True)
    kafka.close()
    print("consumer stopped cleanly", flush=True)


if __name__ == "__main__":
    main()
