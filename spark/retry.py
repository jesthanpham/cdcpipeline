"""Runs an Iceberg maintenance call again if the consumer committed first.

Both write to the same table, so Spark sometimes loses the race. Iceberg would normally try
again by itself, but the consumer's tables switch that off (commit.retry.num-retries=0, see
app/consumer.py), and that setting counts for every writer. Trying again is safe here: a lost
race means nothing was committed, and these jobs only reorganise files, they never add rows.
"""
import time

ATTEMPTS = 5


def call(spark, statement: str) -> dict:
    for attempt in range(1, ATTEMPTS + 1):
        try:
            return spark.sql(statement).first().asDict() | {"commit_races_lost": attempt - 1}
        except Exception as e:
            # CommitStateUnknownException means we can't tell if it committed. Don't touch that one.
            lost = "CommitFailedException" in str(e) and "CommitStateUnknownException" not in str(e)
            if not lost or attempt == ATTEMPTS:
                raise
            print(f"lost a commit race, attempt {attempt}", flush=True)
            time.sleep(1)
