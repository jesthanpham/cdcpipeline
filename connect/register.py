"""Give Debezium its config, then wait until it is really reading the WAL."""
import json
import time
import urllib.request

import psycopg

URL = "http://connect:8083/connectors/payments/config"

body = open("/connect/connector.json", "rb").read()
json.loads(body)

for _ in range(120):
    try:
        req = urllib.request.Request(URL, body, {"Content-Type": "application/json"}, method="PUT")
        urllib.request.urlopen(req, timeout=10)
        break
    except OSError as e:
        print("waiting for Kafka Connect:", e, flush=True)
        time.sleep(2)
else:
    raise SystemExit("Kafka Connect never accepted the connector config")

# The load must not start before this. Rows changed before Debezium starts
# streaming would show up as one starting copy, with their history missing.
with psycopg.connect("postgresql://app:app@postgres/payments", autocommit=True) as pg:
    for _ in range(120):
        row = pg.execute("SELECT active FROM pg_replication_slots WHERE slot_name='debezium'").fetchone()
        if row and row[0]:
            print("Debezium is streaming", flush=True)
            raise SystemExit(0)
        time.sleep(1)
raise SystemExit("Debezium never started streaming")
