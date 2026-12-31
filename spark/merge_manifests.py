"""Merges the lists of data files (manifests), and leaves the data files alone.

Only the benchmark uses this, to see how much of the gain from compaction comes from the lists.
"""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("merge_manifests").getOrCreate()
for table in ("accounts", "transfers"):
    print(table, spark.sql(f"CALL lake.system.rewrite_manifests('changelog.{table}')").first().asDict())
