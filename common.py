"""Shared helpers: trip IDs, the simulated lane reader, and the fake bank."""
import hashlib
import random

WINDOW_SECONDS = 120  # "same tag + same plaza within 2 minutes = one trip"


def trip_id(tag: str, plaza: str, ts: float) -> str:
    """Same tag + same plaza + same 2-minute window -> same ID.

    This ID is the *idempotency key*: no matter how many times we process
    reads of one crossing, they all map to one trip_id, so the database's
    UNIQUE constraint lets only one debit through.
    Known limit: two reads that straddle a window boundary get different IDs.
    (A good improvement: also check the neighbouring window.)
    """
    window = int(ts) // WINDOW_SECONDS
    return hashlib.sha256(f"{tag}|{plaza}|{window}".encode()).hexdigest()[:16]


def neighbour_trip_ids(tag: str, plaza: str, ts: float):
    """IDs for the previous, current and next window. If ANY of them is already
    debited, this read belongs to an existing trip (fixes the boundary case)."""
    return [trip_id(tag, plaza, ts + d) for d in (-WINDOW_SECONDS, 0, WINDOW_SECONDS)]


def simulate_reads(n_vehicles=500, lanes=8, plaza="Nelamangala", seed=1):
    """Fake lane reader. Each vehicle crossing is read 1-3 times.

    Every event carries `crossing_id`, the ground truth, so we can later
    count how many times each real crossing was charged.
    """
    rng = random.Random(seed)
    events = []
    tag_pool = iter(rng.sample(range(1, 10**7), n_vehicles + lanes))  # unique tags
    for lane in range(lanes):
        t = rng.uniform(0, 5)
        for _ in range(n_vehicles // lanes):
            t += rng.uniform(2, 4)  # a vehicle every 2-4 s per lane
            tag = f"TAG{next(tag_pool):07d}"
            crossing = f"{plaza}-{lane}-{int(t * 1000)}"
            for k in range(rng.randint(1, 3)):  # slow vehicle: read 1-3 times
                events.append({
                    "tag": tag, "plaza": plaza, "lane": lane,
                    "ts": t + k * rng.uniform(0.2, 0.8),
                    "crossing_id": crossing,
                })
    events.sort(key=lambda e: e["ts"])
    return events


def bank_delay(rng, down=False):
    """Random bank latency 50 ms .. 8 s; None means timeout."""
    if down:
        return None
    return rng.choice([0.05, 0.1, 0.3, 1.0, 3.0, 8.0])
