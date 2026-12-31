"""Kill the consumer at an exact point, restart it, and let the Spark job judge. Repeat.

  python3 scripts/kill_test.py --mode exactly_once --rounds 20

WARNING: starts by wiping this project's data, unless you pass --keep.
The load keeps writing through every kill. It is only paused for the check itself.
"""
import argparse
import json
import random
import time
from datetime import datetime, timezone

from pipeline import ROOT, check, compose, psql, reset, skipped, start_consumer, wait_for_log

POINTS = ["mid_write", "after_commit", "schema_change", "schema_after_commit"]


def change_schema(n):
    """Odd: add an int column. Even: widen that same column to bigint."""
    column = f"extra_{(n + 1) // 2}"
    statement = (f"ALTER TABLE transfers ADD COLUMN {column} integer" if n % 2
                 else f"ALTER TABLE transfers ALTER COLUMN {column} TYPE bigint")
    psql(statement)
    return statement


def kill_round(mode, point, rng, schema_no):
    nth = 1 if point.startswith("schema") else rng.randint(1, 4)
    start_consumer(mode, point, nth)
    statement = None
    if point.startswith("schema"):
        wait_for_log("wrote")  # it is up and streaming before the schema changes under it
        statement = change_schema(schema_no)
    line = wait_for_log("KILL POINT")
    container = compose("ps", "-aq", "consumer").stdout.strip()
    skipped_before = skipped()
    compose("kill", "-s", "SIGKILL", "consumer")
    code = compose("ps", "-a", "--format", "{{.ExitCode}}", "consumer").stdout.strip()
    if code != "137":
        raise RuntimeError(f"consumer {container} was not killed by SIGKILL, exit code {code}")
    down = round(rng.uniform(0, 5), 1)
    time.sleep(down)
    start_consumer(mode)
    resumed = wait_for_log("consumer starting at")
    return {"point": point, "nth": nth, "alter": statement, "stopped_at": line, "exit_code": 137,
            "seconds_down": down, "resumed": resumed, "report": check(), "skipped": skipped_before + skipped()}


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", choices=["naive", "exactly_once"], required=True)
    p.add_argument("--rounds", type=int, default=5, help="kills per point")
    p.add_argument("--points", nargs="+", choices=POINTS, default=POINTS)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--keep", action="store_true", help="carry on with the data that is there")
    p.add_argument("--out")
    args = p.parse_args()

    rng = random.Random(args.seed)
    order = [pt for _ in range(args.rounds) for pt in rng.sample(args.points, len(args.points))]
    out = ROOT / (args.out or f"results/kills_{args.mode}.jsonl")
    if not args.keep:
        reset()
    out.write_text("")
    duplicates_before, schema_no, summary = 0, 0, {pt: [0, 0, 0] for pt in args.points}
    for i, point in enumerate(order, 1):
        schema_no += point.startswith("schema")
        r = kill_round(args.mode, point, rng, schema_no)
        t, a = r["report"]["transfers"], r["report"]["accounts"]
        total = t["duplicate_rows"] + a["duplicate_rows"]
        missing = t["missing"] + a["missing"] + a["missing_changes"]
        r |= {"round": i, "at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
              "new_duplicates": total - duplicates_before}
        duplicates_before = total
        with out.open("a") as f:
            f.write(json.dumps(r) + "\n")
        s = summary[point]
        s[0] += 1
        s[1] += r["new_duplicates"]
        s[2] = max(s[2], missing)
        print(f"{i}/{len(order)} {point}: new duplicates {r['new_duplicates']}, missing {missing}, "
              f"match {r['report']['match']}", flush=True)
        if args.mode == "exactly_once" and not r["report"]["match"]:
            print("STOPPING: the exactly-once consumer did not match.\n" + json.dumps(r, indent=2))
            raise SystemExit(1)
        # Only a Debezium crash should make the consumer skip anything. If it skips after its own
        # crash, the saved position is wrong and the skip rule is hiding it.
        if args.mode == "exactly_once" and r["skipped"]:
            print(f"STOPPING: the consumer re-read {r['skipped']} changes, so its saved position was wrong.")
            raise SystemExit(1)
    print(f"\n{'kill point':22}{'kills':>6}{'duplicates':>12}{'missing':>9}")
    for point, (kills, dup, miss) in summary.items():
        print(f"{point:22}{kills:>6}{dup:>12}{miss:>9}")


if __name__ == "__main__":
    main()
