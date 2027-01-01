"""Merges the small files in both changelog tables with Iceberg's rewrite_data_files."""
import json

from pyspark.sql import SparkSession

from retry import call

spark = SparkSession.builder.appName("compact").getOrCreate()
report = {}
for table in ("accounts", "transfers"):
    # Defaults on purpose: binpack, 512 MB target, any group of 5 or more files gets merged.
    r = call(spark, f"CALL lake.system.rewrite_data_files(table => 'changelog.{table}')")
    report[table] = {k: r[k] for k in ("rewritten_data_files_count", "added_data_files_count", "rewritten_bytes_count",
                                       "commit_races_lost")}
print("COMPACT " + json.dumps(report))
