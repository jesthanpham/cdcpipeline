"""Step 6: let small files pile up, merge manifests, then compact with Spark, and time queries on all three.

  python3 scripts/benchmark.py --minutes 60

WARNING: starts by wiping this project's data. The files come from the normal
settings in .env (commit every COMMIT_INTERVAL_SECONDS); nothing is changed to make more of them.
"""
import argparse
import json
import os
import time

from pipeline import ROOT, check, compact, compose, reset, start_consumer, wait_for_log

p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
p.add_argument("--minutes", type=float, default=60)
args = p.parse_args()

reset()
start_consumer("exactly_once")
wait_for_log("wrote")
print(f"collecting for {args.minutes} minutes", flush=True)
time.sleep(args.minutes * 60)

report = {"minutes": args.minutes, "check_before": check()}
compose("stop", "load")
time.sleep(12)  # let the last batch land
compose("stop", "consumer")  # nothing else may use the CPU or change the tables while we measure


def tool(*args):
    out = compose("run", "--rm", "tools", "python", "benchmark.py", *args).stdout
    print(out, flush=True)
    return out


tool("save", "before")
compose("run", "--rm", "spark", "/jobs/merge_manifests.py")
tool("save", "manifests_merged")  # same data files, only the lists of files are merged
report["compaction"] = compact()
tool("save", "after")
report["load_average_at_start"] = os.getloadavg()  # so a busy Mac shows up in the results
bench = next(x for x in tool("run").splitlines() if x.startswith("BENCH "))
report["benchmark"] = json.loads(bench.removeprefix("BENCH "))["states"]
report["tables"] = json.loads((ROOT / "results/benchmark/states.json").read_text())

# The newest snapshot is now Spark's and has no position in it. The consumer must still find its place.
start_consumer("exactly_once")
report["resumed_after_compaction"] = wait_for_log("consumer starting at")
compose("start", "load")
wait_for_log("wrote")
report["check_after"] = check()
(ROOT / "results/compaction.json").write_text(json.dumps(report, indent=2) + "\n")
print(json.dumps(report, indent=2))
raise SystemExit(0 if report["check_before"]["match"] and report["check_after"]["match"] else 1)
