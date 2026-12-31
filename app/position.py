"""How far the consumer has read, stored inside the Iceberg commit itself.

Every append carries the next Redpanda offset in its snapshot's properties. The data
and the position are one commit, so they are saved together or not at all.
"""
import json

from pyiceberg.table import Table

KEY = "cdc.position"


class PositionError(Exception):
    """We can't be sure where to continue. Stopping is safer than guessing."""


def properties(topic: str, partition: int, next_offset: int) -> dict[str, str]:
    return {KEY: json.dumps({"topic": topic, "partition": partition, "next_offset": next_offset})}


def next_offset(table: Table, topic: str, partition: int) -> int:
    """The offset to read next, according to the table. 0 if nothing was ever written.

    The newest snapshot may not be ours: compaction makes snapshots too, without a
    position. So walk back through the parents until we find one that has it.
    """
    snapshot = table.current_snapshot()
    if snapshot is None:
        return 0
    while snapshot is not None:
        saved = snapshot.summary.additional_properties.get(KEY) if snapshot.summary else None
        if saved:
            position = json.loads(saved)
            if (position["topic"], position["partition"]) != (topic, partition):
                raise PositionError(f"{table.name()} was written from {position}, not from {topic}/{partition}")
            return position["next_offset"]
        parent = snapshot.parent_snapshot_id
        snapshot = table.snapshot_by_id(parent) if parent is not None else None
    raise PositionError(
        f"{table.name()} has data but no saved position. It was written by the naive consumer, "
        "or the snapshots that held the position were expired."
    )
