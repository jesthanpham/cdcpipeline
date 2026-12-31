"""Turns Debezium messages into rows, and works out what changed in the schema."""
import json
from dataclasses import dataclass
from datetime import datetime, timezone

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import (
    BooleanType, DoubleType, FloatType, IcebergType, IntegerType, LongType,
    NestedField, StringType, TimestamptzType,
)

# "r" is a row from Debezium's starting copy: the first time we see that row.
OPS = {"c": "insert", "r": "insert", "u": "update", "d": "delete"}

# Columns we add in front of the row's own columns.
META = [
    ("cdc_op", StringType()),
    ("cdc_lsn", LongType()),
    ("cdc_tx_id", LongType()),
    ("cdc_ts", TimestamptzType()),
    ("kafka_partition", IntegerType()),
    ("kafka_offset", LongType()),
]

TYPES = {
    "boolean": BooleanType(), "int16": IntegerType(), "int32": IntegerType(), "int64": LongType(),
    "float": FloatType(), "double": DoubleType(), "string": StringType(),
}
ARROW = {
    BooleanType(): pa.bool_(), IntegerType(): pa.int32(), LongType(): pa.int64(),
    FloatType(): pa.float32(), DoubleType(): pa.float64(), StringType(): pa.large_string(),
    TimestamptzType(): pa.timestamp("us", tz="UTC"),
}
# The only type changes we accept. Both are safe: every old value still fits.
WIDENINGS = {(IntegerType(), LongType()), (FloatType(), DoubleType())}


class UnsupportedChange(Exception):
    """A change we will not guess about. The consumer stops instead."""


@dataclass
class Change:
    row: dict
    columns: dict[str, IcebergType]
    partition: int
    offset: int


def iceberg_type(field: dict) -> IcebergType:
    logical = field.get("name")
    if logical == "io.debezium.time.ZonedTimestamp":
        return TimestamptzType()
    if logical is None and field["type"] in TYPES:
        return TYPES[field["type"]]
    raise UnsupportedChange(f"column {field.get('field')}: no rule for {field['type']} / {logical}")


def parse(value: bytes, partition: int, offset: int) -> Change:
    message = json.loads(value)
    payload = message["payload"]
    if payload["op"] not in OPS:
        raise UnsupportedChange(f"operation {payload['op']!r} at offset {offset}")
    side = "before" if payload["op"] == "d" else "after"
    fields = next(f for f in message["schema"]["fields"] if f["field"] == side)["fields"]
    columns = {f["field"]: iceberg_type(f) for f in fields}
    source = payload["source"]
    row = {
        name: datetime.fromisoformat(v) if v is not None and columns[name] == TimestamptzType() else v
        for name, v in payload[side].items()
    }
    row |= {
        "cdc_op": OPS[payload["op"]],
        "cdc_lsn": source["lsn"],
        "cdc_tx_id": source["txId"],
        "cdc_ts": datetime.fromtimestamp(source["ts_ms"] / 1000, timezone.utc),
        "kafka_partition": partition,
        "kafka_offset": offset,
    }
    return Change(row, columns, partition, offset)


def schema_changes(current: dict[str, IcebergType], batch: list[Change]) -> dict[str, IcebergType]:
    """Columns to add or widen so the table can hold this batch.

    It compares the table as it is now with what the messages need. So seeing
    the same schema change twice is harmless: the second time there is no
    difference and this returns {}. Old messages with a narrower type, read
    again after the column was widened, also change nothing.
    """
    needed = dict(current)
    seen = set()
    for change in batch:
        signature = tuple(change.columns.items())
        if signature in seen:
            continue
        seen.add(signature)
        for name, new in change.columns.items():
            old = needed.get(name)
            if old is None or (old, new) in WIDENINGS:
                needed[name] = new
            elif old != new and (new, old) not in WIDENINGS:
                raise UnsupportedChange(f"column {name}: cannot go from {old} to {new}")
    return {name: t for name, t in needed.items() if current.get(name) != t}


def table_columns(schema: Schema) -> dict[str, IcebergType]:
    return {f.name: f.field_type for f in schema.fields}


def new_table_schema(batch: list[Change]) -> Schema:
    columns = dict(META) | schema_changes({}, batch)
    return Schema(*[NestedField(i, n, t, required=False) for i, (n, t) in enumerate(columns.items(), 1)])


def to_arrow(schema: Schema, batch: list[Change]) -> pa.Table:
    return pa.table({
        f.name: pa.array([c.row.get(f.name) for c in batch], ARROW[f.field_type]) for f in schema.fields
    })
