"""Step 5: add a column and widen another while everything runs. No restart, no rewrite.

Works on the data that is there. Run once per fresh database: python3 scripts/schema_test.py
"""
import json
import time

from pipeline import ROOT, check, compose, psql, start_consumer, table_info, wait_for_log


def started_at():
    cid = compose("ps", "-q", "consumer").stdout.strip()
    import subprocess
    return subprocess.run(["docker", "inspect", "-f", "{{.Id}} {{.State.StartedAt}}", cid],
                          capture_output=True, text=True, check=True).stdout.strip()


start_consumer("exactly_once")
wait_for_log("transfers: wrote")
process, before = started_at(), table_info()["transfers"]

psql("ALTER TABLE transfers ADD COLUMN memo text")
wait_for_log("'memo': 'string'")
psql("ALTER TABLE transfers ALTER COLUMN amount_cents TYPE bigint")
wait_for_log("'amount_cents': 'long'")
time.sleep(20)  # let some rows with the new shape through

report = check()
after = table_info()["transfers"]
result = {
    "same_process_throughout": process == started_at(),
    "old_files_untouched": set(before["file_paths"]) <= set(after["file_paths"]),
    "files_before": before["data_files"],
    "files_after": after["data_files"],
    "memo": [before["columns"].get("memo"), after["columns"]["memo"]],
    "amount_cents": [before["columns"]["amount_cents"], after["columns"]["amount_cents"]],
    "transfers_with_memo": int(psql("SELECT count(*) FROM transfers WHERE memo IS NOT NULL")),
    "amounts_too_big_for_int": int(psql("SELECT count(*) FROM transfers WHERE amount_cents > 2147483647")),
    "report": report,
}
(ROOT / "results/schema_change.json").write_text(json.dumps(result, indent=2) + "\n")
print(json.dumps(result, indent=2))
ok = (report["match"] and result["same_process_throughout"] and result["old_files_untouched"]
      and result["transfers_with_memo"] and result["amounts_too_big_for_int"])
raise SystemExit(0 if ok else 1)
