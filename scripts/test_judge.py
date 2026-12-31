"""Checks the checker: damage Iceberg in four known ways and see that reconcile reports exactly those.

WARNING: wipes this project's data before and after.
"""
import json
import time

from pipeline import ROOT, check, compose, reset, start_consumer

reset()
start_consumer("naive")
time.sleep(30)
before = check()
compose("run", "--rm", "tools", "python", "tamper.py")
after = check()
got = {
    "lost transfer": after["transfers"]["missing"],
    "lost update mid-history": after["accounts"]["missing_changes"],
    "duplicated change": after["transfers"]["duplicate_rows"],
    "row never in Postgres": after["transfers"]["never_in_postgres"],
}
reset()
ok = before["match"] and not after["match"] and set(got.values()) == {1}
(ROOT / "results/judge.json").write_text(json.dumps({"clean_run": before, "after_damage": after}, indent=2) + "\n")
print("clean run matched:", before["match"], "| damage found (each should be 1):", got)
raise SystemExit(0 if ok else 1)
