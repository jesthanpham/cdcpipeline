"""Checks the checker: plant one fault at a time in Iceberg and see that reconcile catches each one.

WARNING: wipes this project's data before and after. Takes about 5 minutes.
"""
import json
import time

from pipeline import ROOT, compose, reconcile, reset, start_consumer, wait_for_log

# fault: (table, the field that must report it, how many)
FAULTS = {
    "transfer lost": ("transfers", "missing", 1),
    "transfer that never existed": ("transfers", "never_in_postgres", 1),
    "transfer twice, same LSN": ("transfers", "duplicate_rows", 1),
    "transfer twice, new LSN": ("transfers", "inserted_twice", 1),
    "account update lost mid-history": ("accounts", "missing_changes", 1),
    "account update twice, new LSN": ("accounts", "versions_seen_twice", 1),
    "old balance changed": ("accounts", "wrong_balance_steps", 2),  # the step into it and the step out of it
    "update recorded as insert": ("accounts", "wrong_operations", 1),
    "deleted account's history lost": ("accounts", "wrong_balance_steps", None),  # one per transfer it ever made
    "deleted account's last balance changed": ("accounts", "wrong_deleted_values", 1),
}


def tamper(what):
    compose("run", "--rm", "tools", "python", "tamper.py", what)


reset()
start_consumer("exactly_once")
wait_for_log("wrote")
time.sleep(45)  # long enough for the load to have closed an account
compose("stop", "load")
compose("run", "--rm", "tools", "python", "drain.py")
compose("stop", "consumer")

before, faults = reconcile(), {}
print("no fault:", "MATCH" if before["match"] else "DOES NOT MATCH", flush=True)
for fault, (table, field, count) in FAULTS.items():
    tamper(fault)
    report = reconcile()
    tamper("undo")
    found = report[table][field]
    caught = not report["match"] and (found == count if count else found > 0)
    faults[fault] = {"caught": caught, "field": f"{table}.{field}", "found": found, "report": report}
    print(f"{'caught' if caught else 'MISSED':7} {fault} ({field}: {found})", flush=True)
after = reconcile()
print("all undone:", "MATCH" if after["match"] else "DOES NOT MATCH")
reset()
(ROOT / "results/judge.json").write_text(json.dumps({"no_fault": before, "faults": faults, "undone": after}, indent=2) + "\n")
raise SystemExit(0 if before["match"] and after["match"] and all(f["caught"] for f in faults.values()) else 1)
