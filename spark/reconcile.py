"""The judge. Compares Iceberg with Postgres and exits 1 if they differ in any way.

Run it when writes have stopped and the consumer has caught up (scripts/check.py
does that). It trusts nothing the consumer says: it reads both sides itself.
"""
import json
import sys

from pyspark.sql import SparkSession, Window, functions as F

spark = SparkSession.builder.appName("reconcile").getOrCreate()


def postgres(table):
    return (
        spark.read.format("jdbc")
        .option("url", "jdbc:postgresql://postgres/payments")
        .option("user", "app").option("password", "app")
        .option("dbtable", table).load()
    )


def differing_rows(a, b, columns):
    """Rows whose id is on both sides but whose values differ. Nulls compare as equal."""
    same = F.lit(True)
    for c in columns:
        same = same & F.col(f"a.{c}").eqNullSafe(F.col(f"b.{c}"))
    return a.alias("a").join(b.alias("b"), F.col("a.id") == F.col("b.id")).filter(~same).count()


def column_problems(pg, ice):
    """Columns Iceberg lacks, or holds with a different type than Postgres."""
    have = dict(ice.dtypes)
    return [f"{c}: postgres {t}, iceberg {have.get(c, 'missing')}" for c, t in pg.dtypes if have.get(c) != t]


def duplicates(log):
    """The same change more than once. LSN + transaction + operation + id names one change in the WAL."""
    d = log.groupBy("cdc_lsn", "cdc_tx_id", "cdc_op", "id").count().filter("count > 1")
    changes, extra = d.agg(F.count("*"), F.coalesce(F.sum(F.col("count") - 1), F.lit(0))).first()
    return {"changes_seen_twice": changes, "duplicate_rows": extra}


def check_transfers(pg, log):
    columns = [c for c in pg.columns if c in log.columns]
    inserts = log.filter("cdc_op = 'insert'")
    one_each = inserts.dropDuplicates(["id"])
    return {
        "postgres_rows": pg.count(),
        "iceberg_rows": log.count(),
        "row_count_off": abs(log.count() - pg.count()),
        "missing": pg.join(one_each, "id", "left_anti").count(),
        "never_in_postgres": one_each.join(pg, "id", "left_anti").count(),
        # Whatever the LSN says. A new Debezium snapshot sends old rows again with new LSNs.
        "inserted_twice": inserts.groupBy("id").count().filter("count > 1").count(),
        "wrong_values": differing_rows(pg, one_each, columns),
        "unexpected_operations": log.filter("cdc_op <> 'insert'").count(),
        "column_problems": column_problems(pg, log),
        **duplicates(log),
    }


def wrong_balance_steps(versions, transfers):
    """Balance changes that don't equal the transfers made in the same transaction, in either direction.

    Postgres only knows today's balance, so old ones are checked against the transfers instead.
    This is true of our load, where only transfers move money.
    """
    history = Window.partitionBy("id").orderBy("version")
    steps = (
        versions.withColumn("before", F.lag("balance_cents").over(history)).filter("before IS NOT NULL")
        .groupBy(F.col("cdc_tx_id").alias("tx"), F.col("id").alias("account"))
        .agg(F.sum(F.col("balance_cents") - F.col("before")).alias("step"))
    )
    amount = F.col("amount_cents").cast("bigint")
    moved = (
        transfers.select(F.col("cdc_tx_id").alias("tx"), F.col("from_account").alias("account"), (-amount).alias("cents"))
        .unionAll(transfers.select("cdc_tx_id", "to_account", amount))
        .groupBy("tx", "account").agg(F.sum("cents").alias("moved"))
    )
    return steps.join(moved, ["tx", "account"], "full").filter("NOT (step <=> moved)").count()


def check_accounts(pg, log, transfers):
    columns = [c for c in pg.columns if c in log.columns]
    deletes, others = log.filter("cdc_op = 'delete'"), log.filter("cdc_op <> 'delete'")

    # Current state = the newest change for each id, unless that change is a delete.
    newest = Window.partitionBy("id").orderBy(F.desc("cdc_lsn"), F.desc("kafka_offset"))
    last = log.withColumn("n", F.row_number().over(newest)).filter("n = 1").drop("n")
    rebuilt = last.filter("cdc_op <> 'delete'")

    # version goes 1, 2, 3... so each account should have every version up to its latest.
    versions = others.dropDuplicates(["id", "version"])
    latest = pg.select("id", "version").unionByName(last.filter("cdc_op = 'delete'").select("id", "version"))
    expected = latest.select("id", F.explode(F.sequence(F.lit(1), "version")).alias("version"))

    last_values = versions.select("id", "version", F.col("balance_cents").alias("known"))
    return {
        "postgres_rows": pg.count(),
        "iceberg_rows": log.count(),
        "rebuilt_rows": rebuilt.count(),
        # iceberg_rows is one per change, so the row count to compare is the rebuilt one.
        "row_count_off": abs(rebuilt.count() - pg.count()),
        "missing": pg.join(rebuilt, "id", "left_anti").count(),
        "missing_changes": expected.join(versions, ["id", "version"], "left_anti").count(),
        "never_in_postgres": rebuilt.join(pg, "id", "left_anti").count()
        + versions.join(expected, ["id", "version"], "left_anti").count(),
        "versions_seen_twice": others.groupBy("id", "version").count().filter("count > 1").count()
        + deletes.groupBy("id").count().filter("count > 1").count(),
        "wrong_operations": others.filter("(cdc_op = 'insert') <> (version = 1)").count(),
        "wrong_values": differing_rows(pg, rebuilt, columns),
        "wrong_balance_steps": wrong_balance_steps(versions, transfers.filter("cdc_op = 'insert'").dropDuplicates(["id"])),
        "wrong_deleted_values": deletes.join(last_values, ["id", "version"], "left")
        .filter("NOT (balance_cents <=> known)").count(),
        "column_problems": column_problems(pg, log),
        **duplicates(log),
    }


pg = {t: postgres(t).cache() for t in ("transfers", "accounts")}
log = {t: spark.table(f"lake.changelog.{t}").cache() for t in ("transfers", "accounts")}
report = {
    "transfers": check_transfers(pg["transfers"], log["transfers"]),
    "accounts": check_accounts(pg["accounts"], log["accounts"], log["transfers"]),
}
# Reported, but not faults by themselves.
COUNTS = {"postgres_rows", "iceberg_rows", "rebuilt_rows"}
report["match"] = not any(v for t in report.values() for k, v in t.items() if k not in COUNTS)
print("RECONCILE " + json.dumps(report))
spark.stop()
sys.exit(0 if report["match"] else 1)
