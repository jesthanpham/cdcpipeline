"""Kill Debezium, not the consumer. It resends changes, and the consumer must skip exactly those.

WARNING: starts by wiping this project's data. Takes about 9 minutes.

Debezium saves its place once a minute, so each kill comes later than that. Killing it before
its first save makes it start over with a new snapshot, which this project does not handle.
A slow writer also holds a transaction open across several batches each round. Its row arrives
with a lower LSN than rows already saved, and must not be mistaken for a repeat.
"""
import json
import subprocess
import threading
import time

from pipeline import ROOT, check, compose, reset, skipped, start_consumer, wait_for_log

ROUNDS = 3


def slow_writer(n):
    subprocess.run(["docker", "compose", "exec", "-T", "postgres", "psql", "-U", "app", "-d", "payments"], cwd=ROOT,
                   input=f"BEGIN; INSERT INTO accounts (owner, balance_cents) VALUES ('slow-{n}', 1); "
                         "SELECT pg_sleep(12); COMMIT;", text=True, check=True, capture_output=True)


reset()
start_consumer("exactly_once")
wait_for_log("wrote")
rounds, before = [], 0
for n in range(1, ROUNDS + 1):
    time.sleep(80)
    writer = threading.Thread(target=slow_writer, args=(n,))
    writer.start()
    writer.join()
    compose("kill", "-s", "SIGKILL", "connect")
    compose("start", "connect")
    time.sleep(40)
    report = check()
    total = skipped()
    rounds.append({"skipped": total - before, "report": report})
    before = total
    print(f"{n}/{ROUNDS}: skipped {rounds[-1]['skipped']} resent changes, match {report['match']}", flush=True)
(ROOT / "results/debezium_kills.json").write_text(json.dumps(rounds, indent=2) + "\n")
raise SystemExit(0 if before and all(r["report"]["match"] for r in rounds) else 1)
