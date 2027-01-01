"""Small helpers shared by the test scripts. Needs only Python 3 and docker."""
import json
import os
import subprocess
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def compose(*args, check=True, **env):
    r = subprocess.run(["docker", "compose", *args], cwd=ROOT, env=os.environ | env, capture_output=True, text=True)
    if check and r.returncode:
        errors = "\n".join(x[:500] for x in r.stderr.splitlines() if "Exception" in x)[:3000]
        raise RuntimeError(f"docker compose {' '.join(args)}\n{r.stdout[-3000:]}\n{errors}\n{r.stderr[-3000:]}")
    return r


def psql(statement):
    return compose("exec", "-T", "postgres", "psql", "-U", "app", "-d", "payments", "-Atc", statement).stdout.strip()


def start_consumer(mode, kill_at="", nth=1):
    compose("up", "-d", "--no-deps", "--force-recreate", "consumer",
            CONSUMER_MODE=mode, KILL_AT=kill_at, KILL_ON_NTH=str(nth))


def consumer_logs():
    return compose("logs", "--no-log-prefix", "consumer").stdout


def wait_for_log(text, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for line in consumer_logs().splitlines():
            if text in line:
                return line
        if not compose("ps", "-q", "--status", "running", "consumer").stdout.strip():
            raise RuntimeError("the consumer died by itself:\n" + consumer_logs()[-3000:])
        time.sleep(0.5)
    raise RuntimeError(f"never saw {text!r} in the consumer log:\n" + consumer_logs()[-3000:])


def skipped():
    """How many changes this consumer left out because the table already had them."""
    return sum(int(line.split("skipped ")[1].split()[0]) for line in consumer_logs().splitlines() if ": skipped " in line)


def reset():
    """Throw away THIS project's data and start empty."""
    compose("down", "-v", "--remove-orphans")
    compose("up", "-d", "--scale", "consumer=0")


def reconcile():
    """Run the Spark reconcile job on whatever is there."""
    r = compose("run", "--rm", "spark", "/jobs/reconcile.py", check=False)
    lines = [x for x in r.stdout.splitlines() if x.startswith("RECONCILE ")]
    if not lines:
        raise RuntimeError("the reconcile job crashed:\n" + r.stdout[-3000:] + r.stderr[-5000:])
    report = json.loads(lines[-1].removeprefix("RECONCILE "))
    if report["match"] != (r.returncode == 0):
        raise RuntimeError("the reconcile report and its exit code disagree")
    return report


def check():
    """Pause the load, let the pipeline catch up, run the Spark reconcile job, start the load again."""
    compose("stop", "load")
    try:
        compose("run", "--rm", "tools", "python", "drain.py")
        return reconcile()
    finally:
        compose("start", "load")


def table_info():
    out = compose("run", "--rm", "tools", "python", "table_info.py").stdout
    return json.loads(next(x for x in out.splitlines() if x.startswith("INFO ")).removeprefix("INFO "))


def compact():
    r = compose("run", "--rm", "spark", "/jobs/compact.py")
    return json.loads(next(x for x in r.stdout.splitlines() if x.startswith("COMPACT ")).removeprefix("COMPACT "))


def maintain():
    r = compose("run", "--rm", "spark", "/jobs/maintain.py")
    return json.loads(next(x for x in r.stdout.splitlines() if x.startswith("MAINTAIN ")).removeprefix("MAINTAIN "))
