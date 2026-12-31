"""Writes a steady stream of payments into Postgres.

Each transfer is one transaction: insert the transfer, update both accounts.
Now and then it also opens an account, or closes (deletes) one.
The same SEED against an empty database gives the same choices in the same order.
"""
import os
import random
import signal
import time

import psycopg
from psycopg import sql

DSN = os.environ.get("PG_DSN", "postgresql://app:app@postgres/payments")
SEED = int(os.environ.get("SEED", "42"))
RATE = float(os.environ.get("TRANSFERS_PER_SECOND", "50"))
START_ACCOUNTS = 200
BUILT_IN = {"id", "from_account", "to_account", "amount_cents", "created_at"}

running = True


def stop(*_):
    global running
    running = False


def open_account(pg, rng):
    row = pg.execute(
        "INSERT INTO accounts (owner, balance_cents) VALUES (%s, %s) RETURNING id",
        (f"customer-{rng.randrange(10**6):06d}", rng.randrange(10_000, 1_000_000)),
    ).fetchone()
    return row[0]


def transfer_columns(pg):
    return dict(pg.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema='public' AND table_name='transfers' ORDER BY ordinal_position"
    ).fetchall())


def value_for(rng, data_type):
    """A value for a column that was added while we were running."""
    if data_type == "bigint":
        return 2**31 + rng.randrange(10**6)  # too big for an int, so the widening is really used
    if data_type == "integer":
        return rng.randrange(1000)
    return f"note-{rng.randrange(1000)}"


def transfer(pg, rng, ids, columns):
    src, dst = rng.sample(ids, 2)
    # Once the column is a bigint, make about 1 in 10 amounts too big for an int.
    big = columns["amount_cents"] == "bigint" and rng.random() < 0.1
    amount = 2**31 + rng.randrange(10**6) if big else rng.randrange(1, 50_000)
    row = {"from_account": src, "to_account": dst, "amount_cents": amount}
    row |= {c: value_for(rng, t) for c, t in columns.items() if c not in BUILT_IN}
    with pg.transaction():
        pg.execute(
            sql.SQL("INSERT INTO transfers ({}) VALUES ({})").format(
                sql.SQL(", ").join(map(sql.Identifier, row)),
                sql.SQL(", ").join(sql.Placeholder() * len(row)),
            ),
            list(row.values()),
        )
        # Lowest id first, so two writers could never deadlock.
        for account, change in sorted([(src, -amount), (dst, amount)]):
            pg.execute(
                "UPDATE accounts SET balance_cents = balance_cents + %s, version = version + 1, "
                "updated_at = clock_timestamp() WHERE id = %s",
                (change, account),
            )


def main():
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    with psycopg.connect(DSN, autocommit=True, prepare_threshold=None) as pg:
        done = pg.execute("SELECT count(*) FROM transfers").fetchone()[0]
        rng = random.Random(f"{SEED}-{done}")
        ids = [r[0] for r in pg.execute("SELECT id FROM accounts ORDER BY id")]
        while len(ids) < START_ACCOUNTS:
            ids.append(open_account(pg, rng))
        columns = transfer_columns(pg)
        print(f"load: seed={SEED} rate={RATE}/s resuming after {done} transfers", flush=True)

        next_at = time.monotonic()
        last_look = 0.0
        while running:
            if time.monotonic() - last_look > 1:
                columns = transfer_columns(pg)
                last_look = time.monotonic()
            transfer(pg, rng, ids, columns)
            done += 1
            if done % 500 == 0:
                ids.append(open_account(pg, rng))
            if done % 1000 == 0:
                pg.execute("DELETE FROM accounts WHERE id = %s", (ids.pop(rng.randrange(len(ids))),))
                print(f"load: {done} transfers", flush=True)
            next_at += 1 / RATE
            delay = next_at - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            else:
                next_at = time.monotonic()  # fell behind; don't try to catch up in a burst
    print(f"load: stopped cleanly after {done} transfers", flush=True)


if __name__ == "__main__":
    main()
