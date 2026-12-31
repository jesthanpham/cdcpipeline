"""Compact and clean up while the consumer is writing, then kill the consumer and check.

Works on the data that is there. Also plants two stray files, to see that cleanup only removes the old one.
"""
import json
import time

from pipeline import ROOT, check, compact, compose, consumer_logs, maintain, start_consumer, table_info, wait_for_log


def shell(command):
    return compose("run", "--rm", "--no-deps", "tools", "sh", "-c", command).stdout.split()


DATA = "/warehouse/changelog/transfers/data"
shell(f"cp $(ls {DATA}/*.parquet | head -1) {DATA}/stray-new.parquet; "
      f"cp {DATA}/stray-new.parquet {DATA}/stray-old.parquet; touch -d '10 days ago' {DATA}/stray-old.parquet")
rounds = []
for i in range(5):
    start_consumer("exactly_once")
    wait_for_log("wrote")
    time.sleep(35)  # at least 5 new small files, so there is something to compact
    done = compact()
    cleaned = maintain()
    races = consumer_logs().count("lost a commit race")
    compose("kill", "-s", "SIGKILL", "consumer")
    newest = {t: d["newest_snapshot"] for t, d in table_info().items()}
    start_consumer("exactly_once")
    resumed = wait_for_log("consumer starting at")
    report = check()
    rounds.append({"compaction": done, "cleanup": cleaned, "commit_races_lost": races, "newest_snapshot_at_kill": newest,
                   "resumed": resumed, "report": report})
    print(i + 1, "match", report["match"], "races", races, "newest snapshot at kill", newest, flush=True)
strays = shell(f"ls {DATA} | grep stray")
print("stray files left:", strays, "(only the new one should be)")
(ROOT / "results/compact_live.json").write_text(json.dumps({"rounds": rounds, "strays_left": strays}, indent=2) + "\n")
raise SystemExit(0 if all(r["report"]["match"] for r in rounds) and strays == ["stray-new.parquet"] else 1)
