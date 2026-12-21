"""Send simulated tag reads into Kafka.

Key = "plaza:lane"  -> all reads of one lane go to ONE partition, in order.
Run:  python simulator_kafka.py --vehicles 2000 --speed 10
"""
import argparse
import json
import time

from confluent_kafka import Producer

from common import simulate_reads

ap = argparse.ArgumentParser()
ap.add_argument("--vehicles", type=int, default=2000)
ap.add_argument("--speed", type=float, default=10, help="replay speed multiplier")
args = ap.parse_args()

producer = Producer({
    "bootstrap.servers": "localhost:9092",
    "acks": "all",                # wait for all in-sync replicas
    "enable.idempotence": True,   # producer retries never create duplicates
})

events = simulate_reads(n_vehicles=args.vehicles)
start_wall, start_sim = time.time(), events[0]["ts"]
for e in events:
    due = start_wall + (e["ts"] - start_sim) / args.speed
    time.sleep(max(0, due - time.time()))
    producer.produce("tag-reads", key=f"{e['plaza']}:{e['lane']}", value=json.dumps(e))
    producer.poll(0)
producer.flush()
print(f"sent {len(events)} reads")
