"""Does Iceberg match Postgres right now? python3 scripts/check.py"""
import json
import sys

from pipeline import check

report = check()
print(json.dumps(report, indent=2))
print("MATCH" if report["match"] else "DOES NOT MATCH")
sys.exit(not report["match"])
