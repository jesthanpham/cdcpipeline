-- The source tables. Money is stored in whole cents.
CREATE TABLE accounts (
    id            bigserial PRIMARY KEY,
    owner         text        NOT NULL,
    balance_cents bigint      NOT NULL,
    -- Goes up by exactly 1 on every update. It lets the reconcile job notice
    -- a missing update in the middle of a row's history, not just a wrong end state.
    version       integer     NOT NULL DEFAULT 1,
    updated_at    timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE transfers (
    id           bigserial PRIMARY KEY,
    from_account bigint      NOT NULL,
    to_account   bigint      NOT NULL,
    -- Starts as a 4-byte int on purpose. Step 5 widens it to bigint.
    amount_cents integer     NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT clock_timestamp()
);

-- Log the whole old row on updates and deletes, so a delete event says what was deleted.
ALTER TABLE accounts  REPLICA IDENTITY FULL;
ALTER TABLE transfers REPLICA IDENTITY FULL;

-- A separate database holds the Iceberg catalog: the pointer to each table's current metadata file.
CREATE DATABASE iceberg;
