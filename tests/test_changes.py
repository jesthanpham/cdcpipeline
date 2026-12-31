import json

import pytest
from pyiceberg.types import IntegerType, LongType, StringType

from changes import UnsupportedChange, parse, schema_changes


def message(op, row, **types):
    side = "before" if op == "d" else "after"
    fields = [{"field": c, "type": types[c]} for c in row]
    return json.dumps({
        "schema": {"fields": [{"field": "before", "fields": fields}, {"field": "after", "fields": fields}]},
        "payload": {"op": op, side: row, "source": {"lsn": 7, "txId": 3, "ts_ms": 0}},
    }).encode()


def change(row, **types):
    return parse(message("c", row, **types), 0, 1)


def test_delete_keeps_the_old_row():
    c = parse(message("d", {"id": 5}, id="int64"), 0, 9)
    assert (c.row["cdc_op"], c.row["id"], c.row["cdc_lsn"], c.offset) == ("delete", 5, 7, 9)


def test_add_and_widen_are_found():
    batch = [change({"a": 1}, a="int32"), change({"a": 1, "b": "x"}, a="int64", b="string")]
    assert schema_changes({"a": IntegerType()}, batch) == {"a": LongType(), "b": StringType()}


def test_same_schema_change_twice_is_harmless():
    batch = [change({"a": 1}, a="int32"), change({"a": 1, "b": "x"}, a="int64", b="string")]
    table = {"a": IntegerType()}
    table |= schema_changes(table, batch)
    assert schema_changes(table, batch) == {}


def test_old_messages_do_not_narrow_a_column():
    assert schema_changes({"a": LongType()}, [change({"a": 1}, a="int32")]) == {}


def test_a_dropped_column_changes_nothing():
    assert schema_changes({"a": LongType(), "b": StringType()}, [change({"a": 1}, a="int64")]) == {}


def test_unsafe_type_change_stops_the_consumer():
    with pytest.raises(UnsupportedChange):
        schema_changes({"a": LongType()}, [change({"a": "x"}, a="string")])


def test_unknown_type_stops_the_consumer():
    with pytest.raises(UnsupportedChange):
        change({"a": "x"}, a="bytes")
