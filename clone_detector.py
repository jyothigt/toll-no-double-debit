"""Cloned-tag rule: can one tag physically get from plaza A to plaza B in time?

Coordinates are APPROXIMATE, for the simulation only.
Run:  python clone_detector.py
"""
from math import asin, cos, radians, sin, sqrt

PLAZAS = {  # name: (lat, lon)  approximate
    "Nelamangala": (13.10, 77.39),
    "Tumakuru": (13.34, 77.10),
    "Chitradurga": (14.23, 76.40),
}
MAX_KMH = 150  # faster than this is "impossible"
last_seen = {}  # tag -> (plaza, ts). Later: Redis or Kafka Streams state store.


def km(a, b):
    """Straight-line (haversine) distance. Real roads are LONGER, so this
    never over-reports speed -> fewer false blocks."""
    (la1, lo1), (la2, lo2) = PLAZAS[a], PLAZAS[b]
    p1, p2 = radians(la1), radians(la2)
    h = sin((p2 - p1) / 2) ** 2 + cos(p1) * cos(p2) * sin(radians(lo2 - lo1) / 2) ** 2
    return 2 * 6371 * asin(sqrt(h))


def check(tag, plaza, ts):
    prev = last_seen.get(tag)
    last_seen[tag] = (plaza, ts)
    if not prev or prev[0] == plaza:
        return "ok"
    hours = (ts - prev[1]) / 3600
    if hours <= 0:
        return "suspect"
    speed = km(prev[0], plaza) / hours
    return f"suspect ({speed:.0f} km/h)" if speed > MAX_KMH else "ok"


if __name__ == "__main__":
    print(check("TAG1", "Nelamangala", 0))
    print(check("TAG1", "Chitradurga", 7 * 60))     # ~150+ km in 7 min -> impossible
    print(check("TAG2", "Nelamangala", 0))
    print(check("TAG2", "Tumakuru", 60 * 60))       # 1 hour -> fine
