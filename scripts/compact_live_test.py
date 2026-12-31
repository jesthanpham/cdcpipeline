"""Compact while the consumer is writing, then kill the consumer and check. Works on the data that is there."""
import json
import random
import time

from pipeline import ROOT, check, compact, compose, consumer_logs, start_consumer, table_info, wait_for_log

rng, rounds = random.Random(3), []
for i in range(5):
    start_consumer("exactly_once")
    wait_for_log("wrote")
    time.sleep(35)  # at least 5 new small files, so there is something to compact
    done = compact()
    races = consumer_logs().count("lost a commit race")
    compose("kill", "-s", "SIGKILL", "consumer")
    newest = {t: d["newest_snapshot"] for t, d in table_info().items()}
    start_consumer("exactly_once")
    resumed = wait_for_log("consumer starting at")
    report = check()
    rounds.append({"compaction": done, "commit_races_lost": races, "newest_snapshot_at_kill": newest,
                   "resumed": resumed, "report": report})
    print(i + 1, "match", report["match"], "races", races, "newest snapshot at kill", newest, flush=True)
(ROOT / "results/compact_live.json").write_text(json.dumps(rounds, indent=2) + "\n")
raise SystemExit(0 if all(r["report"]["match"] for r in rounds) else 1)
