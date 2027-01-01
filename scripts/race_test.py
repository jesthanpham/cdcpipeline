"""Force commit races: a rival keeps committing to both tables while the consumer writes and Spark cleans up.

Works on the data that is there. In normal use a lost race is rare, so this makes them common.
The rival only changes a table setting nobody reads. Takes a few minutes.
"""
import json
import subprocess

from pipeline import ROOT, check, compact, consumer_logs, maintain, start_consumer, wait_for_log

RIVAL = """
import random, time
from pyiceberg.exceptions import CommitFailedException
from lake import open_catalog
catalog = open_catalog()
while True:
    for name in ("changelog.accounts", "changelog.transfers"):
        try:
            with catalog.load_table(name).transaction() as tx:
                tx.set_properties({"rival": str(time.time())})
        except CommitFailedException:
            pass
        time.sleep(random.uniform(0.1, 0.6))
"""
start_consumer("exactly_once")
wait_for_log("wrote")
rival = subprocess.Popen(["docker", "compose", "run", "--rm", "--name", "cdcpipeline-rival", "tools", "python", "-c", RIVAL],
                         cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
spark_lost = 0
try:
    for _ in range(5):
        done = [*compact().values(), *maintain().values()]
        spark_lost += sum(x["commit_races_lost"] for x in done)
finally:
    subprocess.run(["docker", "kill", "cdcpipeline-rival"], capture_output=True)
    rival.wait()
report = {"spark_races_lost": spark_lost, "consumer_races_lost": consumer_logs().count("lost a commit race"),
          "report": check()}
(ROOT / "results/races.json").write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))
raise SystemExit(0 if spark_lost and report["consumer_races_lost"] and report["report"]["match"] else 1)
