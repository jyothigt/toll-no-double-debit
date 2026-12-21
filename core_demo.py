"""Step 0 + Step 2 of the project, no Kafka needed.

Compares:
  A) NAIVE:  one debit per read, and a retry when the bank 'times out'
  B) SMART:  trip_id + UNIQUE key + INSERT ... ON CONFLICT DO NOTHING,
             with random worker crashes between 'debited' and 'offset saved'

Run:  python core_demo.py
"""
import random
import sqlite3
from collections import Counter

from common import neighbour_trip_ids, simulate_reads, trip_id


class Crash(Exception):
    pass


def double_debits(rows):
    """rows: list of crossing_id, one per debit made. Count extra charges."""
    c = Counter(rows)
    return sum(n - 1 for n in c.values()), len(c)


def run_naive(events, retry_prob, rng):
    db = sqlite3.connect(":memory:")
    db.execute("CREATE TABLE debits(id INTEGER PRIMARY KEY, crossing_id TEXT)")
    for e in events:
        db.execute("INSERT INTO debits(crossing_id) VALUES(?)", (e["crossing_id"],))
        # bank charged us but the reply timed out -> plaza retries
        if rng.random() < retry_prob:
            db.execute("INSERT INTO debits(crossing_id) VALUES(?)", (e["crossing_id"],))
    rows = [r[0] for r in db.execute("SELECT crossing_id FROM debits")]
    return double_debits(rows)


def run_smart(events, retry_prob, crash_prob, rng):
    db = sqlite3.connect(":memory:")
    db.execute("""CREATE TABLE debits(
        trip_id TEXT PRIMARY KEY,          -- the UNIQUE key
        crossing_id TEXT)""")
    db.execute("CREATE TABLE offsets(k INTEGER PRIMARY KEY, pos INTEGER)")
    db.execute("INSERT INTO offsets VALUES(0, 0)")
    crashes = 0

    def worker():
        pos = db.execute("SELECT pos FROM offsets").fetchone()[0]
        while pos < len(events):
            e = events[pos]
            tid = trip_id(e["tag"], e["plaza"], e["ts"])
            tries = 2 if rng.random() < retry_prob else 1  # bank retry
            prev, cur, nxt = neighbour_trip_ids(e["tag"], e["plaza"], e["ts"])
            seen = db.execute(
                "SELECT 1 FROM debits WHERE trip_id IN (?,?,?)",
                (prev, cur, nxt)).fetchone()
            for _ in range(0 if seen else tries):
                db.execute(
                    "INSERT INTO debits(trip_id, crossing_id) VALUES(?,?) "
                    "ON CONFLICT(trip_id) DO NOTHING", (tid, e["crossing_id"]))
            db.commit()                       # debit is saved...
            if rng.random() < crash_prob:     # ...worker dies BEFORE saving offset
                raise Crash()
            pos += 1
            db.execute("UPDATE offsets SET pos=?", (pos,))
            db.commit()

    while True:  # supervisor: restart the worker after every crash
        try:
            worker()
            break
        except Crash:
            crashes += 1  # restart resumes from the last SAVED offset

    rows = [r[0] for r in db.execute("SELECT crossing_id FROM debits")]
    return double_debits(rows), crashes


if __name__ == "__main__":
    rng = random.Random(42)
    events = simulate_reads(n_vehicles=2000, seed=7)
    print(f"{len(events)} tag reads for 2000 real crossings\n")

    extra, real = run_naive(events, retry_prob=0.05, rng=rng)
    print(f"NAIVE : {extra} double debits "
          f"({100 * extra / real:.1f}% of {real} crossings overcharged)")

    (extra, real), crashes = run_smart(events, 0.05, crash_prob=0.02, rng=rng)
    print(f"SMART : {extra} double debits across {crashes} worker crashes "
          f"({real} crossings)")
