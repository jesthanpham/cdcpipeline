"""The judge. Compares Iceberg with Postgres and exits 1 if they differ in any way.

Run it when writes have stopped and the consumer has caught up (scripts/check.py
does that). It trusts nothing the consumer says: it reads both sides itself.
"""
import json
import sys

from pyspark.sql import SparkSession, Window, functions as F

spark = SparkSession.builder.appName("reconcile").getOrCreate()
META = ["cdc_op", "cdc_lsn", "cdc_tx_id", "cdc_ts", "kafka_partition", "kafka_offset"]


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


def check_transfers():
    pg, log = postgres("transfers").cache(), spark.table("lake.changelog.transfers").cache()
    columns = [c for c in pg.columns if c in log.columns]
    inserts = log.filter("cdc_op = 'insert'").dropDuplicates(["id"])
    return {
        "postgres_rows": pg.count(),
        "iceberg_rows": log.count(),
        "missing": pg.join(inserts, "id", "left_anti").count(),
        "never_in_postgres": inserts.join(pg, "id", "left_anti").count(),
        "wrong_values": differing_rows(pg, inserts, columns),
        "unexpected_operations": log.filter("cdc_op <> 'insert'").count(),
        "column_problems": column_problems(pg, log),
        **duplicates(log),
    }


def check_accounts():
    pg, log = postgres("accounts").cache(), spark.table("lake.changelog.accounts").cache()
    columns = [c for c in pg.columns if c in log.columns]

    # Current state = the newest change for each id, unless that change is a delete.
    newest = Window.partitionBy("id").orderBy(F.desc("cdc_lsn"), F.desc("kafka_offset"))
    last = log.withColumn("n", F.row_number().over(newest)).filter("n = 1").drop("n")
    rebuilt = last.filter("cdc_op <> 'delete'")

    # version goes 1, 2, 3... so each account should have every version up to its latest.
    versions = log.filter("cdc_op <> 'delete'").select("id", "version").distinct()
    latest = pg.select("id", "version").unionByName(last.filter("cdc_op = 'delete'").select("id", "version"))
    expected = latest.select("id", F.explode(F.sequence(F.lit(1), "version")).alias("version"))
    return {
        "postgres_rows": pg.count(),
        "iceberg_rows": log.count(),
        "rebuilt_rows": rebuilt.count(),
        "missing": pg.join(rebuilt, "id", "left_anti").count(),
        "missing_changes": expected.join(versions, ["id", "version"], "left_anti").count(),
        "never_in_postgres": rebuilt.join(pg, "id", "left_anti").count()
        + versions.join(expected, ["id", "version"], "left_anti").count(),
        "wrong_values": differing_rows(pg, rebuilt, columns),
        "column_problems": column_problems(pg, log),
        **duplicates(log),
    }


report = {"transfers": check_transfers(), "accounts": check_accounts()}
COUNTS = {"postgres_rows", "iceberg_rows", "rebuilt_rows"}
report["match"] = not any(v for t in report.values() for k, v in t.items() if k not in COUNTS)
print("RECONCILE " + json.dumps(report))
spark.stop()
sys.exit(0 if report["match"] else 1)
