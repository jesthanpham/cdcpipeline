"""Damages the Iceberg copy in one known way, to prove the reconcile job notices. See scripts/test_judge.py.

  python tamper.py <fault>    then    python tamper.py undo
"""
import json
import sys
from pathlib import Path

import pyarrow as pa
from pyiceberg.expressions import And, EqualTo

from lake import open_catalog

UNDO = Path("/warehouse/undo.json")
NEW_LSN = {"cdc_lsn": lambda lsn: lsn + 1}
NAMES = ("transfers", "accounts")
transfers, accounts = (open_catalog().load_table(f"changelog.{n}") for n in NAMES)


def account(row_id, version):
    return And(EqualTo("id", row_id), EqualTo("version", version))


def add_copy(table, row_filter, changes):
    """Append a copy of the matching rows, with some columns changed."""
    found = table.scan(row_filter=row_filter).to_arrow()
    assert found.num_rows == 1, f"expected 1 row for {row_filter}, found {found.num_rows}"
    rows = [r | {c: f(r[c]) for c, f in changes.items()} for r in found.to_pylist()]
    table.append(pa.Table.from_pylist(rows, schema=found.schema))


def change(table, row_filter, changes):
    """Replace the matching row with an altered copy."""
    column = next(iter(changes))
    old = table.scan(row_filter=row_filter).to_arrow()[column].to_pylist()[0]
    add_copy(table, row_filter, changes)
    table.delete(And(row_filter, EqualTo(column, old)))


def a_deleted_account():
    return accounts.scan(row_filter=EqualTo("cdc_op", "delete")).to_arrow()["id"].to_pylist()[0]


FAULTS = {
    "transfer lost": lambda: transfers.delete(EqualTo("id", 10)),
    "transfer that never existed": lambda: add_copy(transfers, EqualTo("id", 11), {"id": lambda _: 999_999_999}),
    "transfer twice, same LSN": lambda: add_copy(transfers, EqualTo("id", 11), {}),
    "transfer twice, new LSN": lambda: add_copy(transfers, EqualTo("id", 11), NEW_LSN),
    "account update lost mid-history": lambda: accounts.delete(account(5, 2)),
    "account update twice, new LSN": lambda: add_copy(accounts, account(5, 2), NEW_LSN),
    "old balance changed": lambda: change(accounts, account(5, 2), {"balance_cents": lambda b: b + 1}),
    "update recorded as insert": lambda: change(accounts, account(5, 2), {"cdc_op": lambda _: "insert"}),
    "deleted account's history lost": lambda: accounts.delete(EqualTo("id", a_deleted_account())),
    "deleted account's last balance changed": lambda: change(
        accounts, And(EqualTo("id", a_deleted_account()), EqualTo("cdc_op", "delete")), {"balance_cents": lambda b: b + 1}),
}

if __name__ == "__main__":
    if sys.argv[1] == "undo":
        for table, snapshot in zip((transfers, accounts), json.loads(UNDO.read_text())):
            if table.current_snapshot().snapshot_id != snapshot:
                table.manage_snapshots().rollback_to_snapshot(snapshot).commit()
    else:
        UNDO.write_text(json.dumps([t.current_snapshot().snapshot_id for t in (transfers, accounts)]))
        FAULTS[sys.argv[1]]()
    print("done:", sys.argv[1])
