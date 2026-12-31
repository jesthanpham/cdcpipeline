"""The commit rules, against a real (local, throwaway) Iceberg catalog."""
import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.types import IntegerType, LongType, StringType

import consumer
import position
from changes import Change

TOPIC = "cdc.public.transfers"


@pytest.fixture
def catalog(tmp_path, monkeypatch):
    monkeypatch.setattr(consumer, "MODE", "exactly_once")
    c = SqlCatalog("t", uri=f"sqlite:///{tmp_path}/c.db", warehouse=f"file://{tmp_path}")
    c.create_namespace("changelog")
    return c


def batch(first, last, kind=LongType(), **extra):
    columns = {"cdc_lsn": LongType(), "cdc_tx_id": LongType(), "cdc_op": StringType(), "id": LongType(),
               "amount": kind} | {k: IntegerType() for k in extra}
    return [Change({"cdc_lsn": 1000 + i, "cdc_tx_id": i, "cdc_op": "insert", "id": i, "amount": 1,
                    "kafka_offset": i} | extra, columns, 0, i) for i in range(first, last + 1)]


def resent(changes, first_offset):
    """The same changes again, further along in Redpanda. What Debezium does after a crash."""
    return [Change(c.row | {"kafka_offset": o}, c.columns, 0, o) for o, c in enumerate(changes, first_offset)]


def table(catalog):
    return catalog.load_table("changelog.transfers")


def offsets(catalog):
    return sorted(table(catalog).scan().to_arrow()["kafka_offset"].to_pylist())


def test_position_is_saved_with_the_data(catalog):
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    assert position.next_offset(table(catalog), TOPIC, 0) == 5


def test_writing_the_same_batch_twice_is_refused(catalog):
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    with pytest.raises(position.PositionError):
        consumer.write_batch(catalog, TOPIC, batch(0, 4))
    assert offsets(catalog) == [0, 1, 2, 3, 4]


def test_losing_a_race_to_the_same_batch_adds_nothing(catalog):
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    stale = table(catalog)  # looked at the table before the other writer committed
    consumer.append(table(catalog), TOPIC, batch(5, 9))
    with pytest.raises(consumer.CommitFailedException):
        consumer.append(stale, TOPIC, batch(5, 9))
    assert offsets(catalog) == list(range(10))


def test_position_is_found_behind_a_snapshot_without_one(catalog):
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    t = table(catalog)
    t.append(pa.table({"id": pa.array([1], pa.int64())}))  # stands in for a compaction snapshot
    assert position.next_offset(table(catalog), TOPIC, 0) == 5


def test_data_without_any_position_is_refused(catalog, monkeypatch):
    monkeypatch.setattr(consumer, "MODE", "naive")
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    with pytest.raises(position.PositionError):
        position.next_offset(table(catalog), TOPIC, 0)


def test_same_schema_change_twice_changes_the_schema_once(catalog):
    consumer.write_batch(catalog, TOPIC, batch(0, 1, IntegerType()))
    consumer.write_batch(catalog, TOPIC, batch(2, 3, LongType(), extra=7))
    after_first = table(catalog).metadata.schemas
    consumer.write_batch(catalog, TOPIC, batch(4, 5, LongType(), extra=7))
    consumer.write_batch(catalog, TOPIC, batch(6, 7, IntegerType()))  # an old, narrower message
    assert table(catalog).metadata.schemas == after_first and len(after_first) == 2
    assert table(catalog).schema().find_type("amount") == LongType()


def test_after_losing_a_race_to_compaction_the_batch_is_written_once(catalog, monkeypatch):
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    stale = table(catalog)
    table(catalog).append(pa.table({"kafka_offset": pa.array([-1], pa.int64())}))  # the "compaction" gets in first
    real, handed_out = consumer.load_or_create, []

    def stale_once(*args):
        handed_out.append(1)
        return stale if len(handed_out) == 1 else real(*args)

    monkeypatch.setattr(consumer, "load_or_create", stale_once)
    monkeypatch.setattr(consumer.time, "sleep", lambda _: None)
    consumer.write_batch(catalog, TOPIC, batch(5, 9))
    assert len(handed_out) == 2
    assert offsets(catalog) == [-1, *range(10)]


def test_resent_changes_are_skipped_and_the_position_still_moves(catalog):
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    consumer.write_batch(catalog, TOPIC, resent(batch(0, 4), 5))
    assert offsets(catalog) == [0, 1, 2, 3, 4]
    assert position.next_offset(table(catalog), TOPIC, 0) == 10


def test_resent_changes_in_the_same_batch_are_skipped(catalog):
    consumer.write_batch(catalog, TOPIC, batch(0, 2) + resent(batch(0, 2), 3) + batch(6, 7))
    assert offsets(catalog) == [0, 1, 2, 6, 7]


def test_a_late_commit_with_a_lower_lsn_is_kept(catalog):
    consumer.write_batch(catalog, TOPIC, batch(10, 14))
    late = batch(15, 15)
    late[0].row["cdc_lsn"] = 1003  # lower than everything saved, but never seen before
    consumer.write_batch(catalog, TOPIC, late)
    assert offsets(catalog) == [10, 11, 12, 13, 14, 15]


def test_the_naive_version_does_not_skip(catalog, monkeypatch):
    monkeypatch.setattr(consumer, "MODE", "naive")
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    consumer.write_batch(catalog, TOPIC, batch(0, 4))
    assert offsets(catalog) == [0, 0, 1, 1, 2, 2, 3, 3, 4, 4]


def test_manifests_are_merged_while_writing(catalog):
    for i in range(101):
        consumer.write_batch(catalog, TOPIC, batch(i, i))
    assert table(catalog).inspect.data_files().num_rows == 101
    assert table(catalog).inspect.manifests().num_rows < 10
