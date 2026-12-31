"""Reads changes from Redpanda and appends them to Iceberg changelog tables.

One changelog table per source table, one row per change. Two modes:

naive          write the batch to Iceberg, then tell Redpanda how far we got.
               Dying between those two steps writes the batch again on restart.
exactly_once   save the position inside the Iceberg commit, and on restart read
               it back from the Iceberg table. Redpanda is never asked. Also leaves out
               changes that are already in the table, for when Debezium resends some.
"""
import os
import signal
import time
from collections import defaultdict

from confluent_kafka import Consumer, KafkaError, KafkaException, TopicPartition
from pyiceberg.exceptions import CommitFailedException, NoSuchTableError
from pyiceberg.expressions import GreaterThanOrEqual

import kill_points
import position
from changes import Change, new_table_schema, parse, schema_changes, table_columns, to_arrow
from lake import NAMESPACE, open_catalog

TOPICS = {"cdc.public.accounts": "accounts", "cdc.public.transfers": "transfers"}
MODE = os.environ.get("CONSUMER_MODE", "exactly_once")
COMMIT_INTERVAL = float(os.environ.get("COMMIT_INTERVAL_SECONDS", "5"))
MAX_BATCH = 20_000  # only matters when catching up; keeps memory bounded
MAX_ATTEMPTS = 5
IDENTITY = ("cdc_lsn", "cdc_tx_id", "cdc_op", "id")  # names one change in the WAL

running = True


def stop(*_):
    global running
    running = False


def without_repeats(table, batch: list[Change]) -> list[Change]:
    """Leave out changes the table already has. If Debezium crashes, it can send some again.

    It has to be this exact change. "Any LSN below the highest one saved" would lose rows:
    transactions arrive in commit order, so one that started early and committed late
    brings lower LSNs than changes we already have.
    """
    seen = set()
    if table.current_snapshot() is not None:
        lowest = min(c.row["cdc_lsn"] for c in batch)
        saved = table.scan(GreaterThanOrEqual("cdc_lsn", lowest), selected_fields=IDENTITY).to_arrow()
        seen = set(zip(*(saved[k].to_pylist() for k in IDENTITY)))
    new = []
    for change in batch:
        identity = tuple(change.row[k] for k in IDENTITY)
        if identity not in seen:
            seen.add(identity)
            new.append(change)
    return new


def append(table, topic: str, batch: list[Change]) -> None:
    """One Iceberg commit holding the schema change (if any), the data and the position."""
    name = TOPICS[topic]
    rows = without_repeats(table, batch) if MODE == "exactly_once" else batch
    if len(rows) < len(batch):
        print(f"{name}: skipped {len(batch) - len(rows)} changes that are already saved", flush=True)
    changed = schema_changes(table_columns(table.schema()), batch)
    saved = position.properties(topic, 0, batch[-1].offset + 1) if MODE == "exactly_once" else {}
    with table.transaction() as tx:
        if changed:
            existing = set(table.schema().column_names)
            with tx.update_schema() as update:
                for column, column_type in changed.items():
                    if column in existing:
                        update.update_column(column, column_type)
                    else:
                        update.add_column(column, column_type)
        tx.append(to_arrow(tx.table_metadata.schema(), rows), snapshot_properties=saved)
        if changed:
            print(f"{name}: schema change {({c: str(t) for c, t in changed.items()})}", flush=True)
            kill_points.reached("schema_change", name)
    # ---- the commit has happened, and nothing else has ----
    if changed:
        kill_points.reached("schema_after_commit", name)
    kill_points.reached("after_commit", name)


def load_or_create(catalog, topic: str, batch: list[Change]):
    identifier = f"{NAMESPACE}.{TOPICS[topic]}"
    try:
        return catalog.load_table(identifier)
    except NoSuchTableError:
        return catalog.create_table(identifier, new_table_schema(batch), properties={
            "format-version": "2",
            # By default PyIceberg quietly retries a commit that lost a race. For us that could
            # append a batch someone else already wrote. Fail instead, look again, then decide.
            "commit.retry.num-retries": "0",
            # A manifest lists data files, and every query reads all of them first. PyIceberg adds one
            # per commit and never merges them unless told to. Spark and Flink merge them by default.
            "commit.manifest-merge.enabled": os.environ.get("MERGE_MANIFESTS", "true"),
        })


def write_batch(catalog, topic: str, batch: list[Change]) -> None:
    for attempt in range(1, MAX_ATTEMPTS + 1):
        table = load_or_create(catalog, topic, batch)
        if MODE == "exactly_once":
            saved = position.next_offset(table, topic, 0)
            if saved > batch[0].offset:
                raise position.PositionError(
                    f"{topic}: the table is already at offset {saved}, but this batch starts at "
                    f"{batch[0].offset}. Is a second consumer running?")
        try:
            return append(table, topic, batch)
        except CommitFailedException:
            # Someone else (such as compaction) changed the table first. Nothing of ours was saved.
            if attempt == MAX_ATTEMPTS:
                raise
            print(f"{TOPICS[topic]}: lost a commit race, checking the table and trying again", flush=True)
            time.sleep(attempt)


def wait_for_topics(kafka) -> None:
    """Debezium creates a topic at the first change to its table, so on a new stack we may be early."""
    while running:
        topics = kafka.list_topics(timeout=30).topics
        missing = [t for t in TOPICS if t not in topics or topics[t].error]
        if not missing:
            return
        print("waiting for topics", missing, flush=True)
        time.sleep(1)


def watermarks(kafka, topic: str) -> tuple[int, int]:
    """The first and next offset Redpanda has. A topic made a moment ago may not have a leader yet."""
    for attempt in range(30):
        try:
            return kafka.get_watermark_offsets(TopicPartition(topic, 0), timeout=30)
        except KafkaException as e:
            if attempt == 29 or e.args[0].code() not in (KafkaError.NOT_LEADER_FOR_PARTITION, KafkaError.LEADER_NOT_AVAILABLE):
                raise
            time.sleep(1)


def starting_offsets(catalog, kafka) -> dict[str, int]:
    if MODE == "naive":
        committed = kafka.committed([TopicPartition(t, 0) for t in TOPICS], timeout=30)
        return {tp.topic: max(tp.offset, 0) for tp in committed}
    starts = {}
    for topic, name in TOPICS.items():
        try:
            starts[topic] = position.next_offset(catalog.load_table(f"{NAMESPACE}.{name}"), topic, 0)
        except NoSuchTableError:
            starts[topic] = 0
        low, high = watermarks(kafka, topic)
        if not low <= starts[topic] <= high:
            raise position.PositionError(
                f"{topic}: the table says continue at {starts[topic]}, but Redpanda only has {low} to {high}")
    return starts


def main():
    if MODE not in ("naive", "exactly_once"):
        raise SystemExit(f"unknown CONSUMER_MODE {MODE!r}")
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    catalog = open_catalog(**kill_points.catalog_options())
    catalog.create_namespace_if_not_exists(NAMESPACE)
    kafka = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA", "redpanda:9092"),
        "group.id": "iceberg-writer",
        "enable.auto.commit": False,
        # If an offset is gone, stop. Jumping to another offset would lose or repeat rows.
        "auto.offset.reset": "error",
        "queued.max.messages.kbytes": 32768,
    })
    wait_for_topics(kafka)
    starts = starting_offsets(catalog, kafka)
    kafka.assign([TopicPartition(t, 0, o) for t, o in starts.items()])
    print(f"{MODE} consumer starting at", starts, flush=True)

    while running:
        batches: dict[str, list[Change]] = defaultdict(list)
        deadline = time.monotonic() + COMMIT_INTERVAL
        while running and time.monotonic() < deadline and sum(map(len, batches.values())) < MAX_BATCH:
            for message in kafka.consume(500, timeout=0.2):
                if message.error():
                    raise KafkaException(message.error())
                batches[message.topic()].append(parse(message.value(), message.partition(), message.offset()))
        for topic, batch in batches.items():
            write_batch(catalog, topic, batch)
            if MODE == "naive":
                kafka.commit(offsets=[TopicPartition(topic, 0, batch[-1].offset + 1)], asynchronous=False)
            print(f"{TOPICS[topic]}: wrote {len(batch)} changes, offsets {batch[0].offset}-{batch[-1].offset}", flush=True)
    kafka.close()
    print("consumer stopped cleanly", flush=True)


if __name__ == "__main__":
    main()
