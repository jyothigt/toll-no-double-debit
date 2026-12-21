"""Debit worker. Run several copies in different terminals = a consumer group.

At-least-once delivery + idempotent debit (UNIQUE trip_id) = effectively once.
Run:  python smart_consumer.py          (add --die-prob 0.01 to test crashes)
"""
import argparse
import json
import os
import random
import sqlite3

from confluent_kafka import Consumer

from common import neighbour_trip_ids, trip_id

ap = argparse.ArgumentParser()
ap.add_argument("--die-prob", type=float, default=0.0)
args = ap.parse_args()

db = sqlite3.connect("ledger.db", timeout=30)  # swap for Postgres later
db.execute("PRAGMA journal_mode=WAL")
db.execute("CREATE TABLE IF NOT EXISTS debits("
           "trip_id TEXT PRIMARY KEY, tag TEXT, plaza TEXT, crossing_id TEXT)")
db.commit()

c = Consumer({
    "bootstrap.servers": "localhost:9092",
    "group.id": "debit-workers",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,   # WE decide when a read counts as done
})
c.subscribe(["tag-reads"])

try:
    while True:
        msg = c.poll(1.0)
        if msg is None or msg.error():
            continue
        e = json.loads(msg.value())
        prev, cur, nxt = neighbour_trip_ids(e["tag"], e["plaza"], e["ts"])
        if not db.execute("SELECT 1 FROM debits WHERE trip_id IN (?,?,?)",
                          (prev, cur, nxt)).fetchone():
            db.execute("INSERT INTO debits VALUES(?,?,?,?) "
                       "ON CONFLICT(trip_id) DO NOTHING",
                       (trip_id(e["tag"], e["plaza"], e["ts"]),
                        e["tag"], e["plaza"], e["crossing_id"]))
            db.commit()
        if random.random() < args.die_prob:
            os._exit(1)            # crash AFTER debit, BEFORE offset commit
        c.commit(msg)              # only now tell Kafka "I finished this one"
finally:
    c.close()
