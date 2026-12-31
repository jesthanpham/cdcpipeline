"""Waits until everything written to Postgres so far has reached Iceberg.

It writes one last marker change to each table, then waits for both markers to show
up in Iceberg. Each topic is in order, so everything before a marker is there too.
This only decides WHEN to check. If it were wrong, the reconcile job would report missing rows.
"""
import sys
import time

import psycopg
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import And, EqualTo

from lake import open_catalog
from load import DSN

TIMEOUT = 300

with psycopg.connect(DSN) as pg:
    a, version = pg.execute(
        "UPDATE accounts SET version = version + 1, updated_at = clock_timestamp() "
        "WHERE id = (SELECT min(id) FROM accounts) RETURNING id, version").fetchone()
    t = pg.execute(
        "INSERT INTO transfers (from_account, to_account, amount_cents) VALUES (%s, %s, 0) RETURNING id", (a, a)
    ).fetchone()[0]

catalog = open_catalog()
waiting = {"accounts": And(EqualTo("id", a), EqualTo("version", version)), "transfers": EqualTo("id", t)}
deadline = time.monotonic() + TIMEOUT
while waiting:
    for name, row_filter in list(waiting.items()):
        try:
            if catalog.load_table(f"changelog.{name}").scan(row_filter=row_filter, limit=1).to_arrow().num_rows:
                del waiting[name]
        except NoSuchTableError:
            pass
    if time.monotonic() > deadline:
        sys.exit(f"timed out waiting for {list(waiting)}")
    time.sleep(1)
print("drained")
