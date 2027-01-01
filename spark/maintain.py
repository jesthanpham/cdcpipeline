"""Cleans up after the pipeline: forgets old snapshots and deletes files no table uses.

The consumer finds its place by walking back from the newest snapshot to the last one that
holds a position. So that snapshot AND everything after it must stay. Keeping only the
newest snapshot and the one with the position would cut the path between them.
"""
import json

from pyspark.sql import SparkSession

from retry import call

spark = SparkSession.builder.appName("maintain").getOrCreate()
report = {}
for table in ("accounts", "transfers"):
    name = f"changelog.{table}"
    before = spark.table(f"lake.{name}.snapshots")
    saved = before.filter("summary['cdc.position'] IS NOT NULL").orderBy("committed_at", ascending=False).first()
    if saved is None:
        raise SystemExit(f"{name}: no snapshot holds a position, so nothing is safe to remove")
    count = before.count()
    r = call(spark, f"CALL lake.system.expire_snapshots(table => '{name}', "
                    f"older_than => TIMESTAMP '{saved.committed_at}')")
    # Default age on purpose: only files older than 3 days. A file the consumer is writing
    # right now isn't in the table yet, so it looks unused too.
    unused = spark.sql(f"CALL lake.system.remove_orphan_files(table => '{name}')").count()
    report[table] = {"snapshots_before": count, "snapshots_after": spark.table(f"lake.{name}.snapshots").count(),
                     "data_files_deleted": r["deleted_data_files_count"],
                     "manifests_deleted": r["deleted_manifest_files_count"], "unused_files_deleted": unused,
                     "commit_races_lost": r["commit_races_lost"]}
print("MAINTAIN " + json.dumps(report))
