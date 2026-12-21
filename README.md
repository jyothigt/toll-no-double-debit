# Toll that never double-debits: a beginner's guide

## Part 1: The concepts, from zero

**The problem.** A FASTag reader at a toll lane reads your windshield tag. It may read the same tag 2-3 times while the car crawls, and the plaza may retry a debit request that actually worked. Result: you pay twice. Meanwhile, if the bank is slow, the barrier stays down and the queue grows.

Four ideas fix this:

1. **Event log (Kafka).** Instead of calling the bank directly from the lane, each tag read is written as an *event* to a durable, append-only list (like a notebook where you only add lines at the bottom). Nothing is lost if a program crashes, because the notebook is stored on disk and copied to other machines.
2. **Partitions and keys.** The notebook is split into 8 parts (partitions). Events with the same *key* (here `plaza:lane`) always go to the same part, in order. Workers share the parts: 8 parts means at most 8 workers are busy at once.
3. **Consumer group and offsets.** A *consumer* reads events. An *offset* is a bookmark ("I have processed up to line 4521"). If a worker dies, another resumes from the bookmark. Because the bookmark is saved *after* the work, a crash can cause the **same event to be processed twice**. That is called *at-least-once delivery*.
4. **Idempotency.** An operation is *idempotent* if doing it twice has the same effect as once. We give every crossing a `trip_id` (a hash of tag + plaza + 2-minute window) and make it the **UNIQUE** key of the debit table. `INSERT ... ON CONFLICT DO NOTHING` then makes a second debit a no-op. **At-least-once + idempotent = effectively once.** This is the key interview answer: Kafka's own "exactly-once" doesn't cover the reader's duplicates or the bank ledger, so the guarantee is yours to build.

Two more ideas for later:
- **Store-and-forward + circuit breaker (Network track).** The gateway checks a local copy of the blacklist, opens the barrier in milliseconds, and sends the debit to the bank in the background with timeouts, retries and backoff. If the link is down, it saves events on disk and replays them later.
- **Cloned tag detection (ML track).** A tag can't be 100 km away 7 minutes later. Compute implied speed between plazas; flag > ~150 km/h.

## Part 2: Files in this folder

| File | What it does |
|---|---|
| `common.py` | trip_id, neighbour-window check, fake lane reader (simulator) |
| `core_demo.py` | **Run first.** Naive vs idempotent debit with random crashes, no Kafka needed |
| `docker-compose.yml` | One Kafka broker |
| `simulator_kafka.py` | Sends simulated reads into Kafka (key = plaza:lane) |
| `smart_consumer.py` | Debit worker, commits offset after debit, safe on restart |
| `clone_detector.py` | Speed-rule clone check |

## Part 3: Build steps

**Step A: see the problem and fix (works now, only needs Python 3):**
```
python core_demo.py
```
Expected (verified): naive overcharges ~108% of crossings; smart = **0 double debits** across ~70 crashes. Read `run_naive` vs `run_smart` side by side until you understand why.

**Step B: bring in Kafka (needs Docker and `pip install confluent-kafka`):**
```
docker compose up -d
docker exec kafka /opt/kafka/bin/kafka-topics.sh --create --topic tag-reads \
  --partitions 8 --bootstrap-server localhost:9092
python smart_consumer.py            # terminal 1 (open more terminals = more workers)
python simulator_kafka.py --speed 10   # terminal 2
```
Watch the lag: `docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group debit-workers`

**Step C: crash tests.** Run workers with `python smart_consumer.py --die-prob 0.01` (restart them in a loop), then check:
```
sqlite3 ledger.db "SELECT COUNT(*), COUNT(DISTINCT crossing_id) FROM debits;"
```
Both numbers must be equal: one debit per real crossing.

**Step D: your track** (pick one to go deep; the PDF's section 5):
- Big Data: run 1, 4, 8 workers at `--speed 10` and plot lag.
- DB: move SQLite to Postgres, store offsets in the same transaction as the debit.
- Network: write `gateway.py` (local blacklist check, async bank call with timeout + circuit breaker, disk buffer).
- ML: extend `clone_detector.py`; inject clones; report precision/recall.

## Part 4: Known limits (be honest in interviews)
- Reads of one crossing that straddle a 2-minute boundary: handled via `neighbour_trip_ids`.
- Two workers handling the same tag in different lanes simultaneously can race; the real fix is keying a second topic by tag.
- Kafka scripts were syntax-checked but need your machine's Docker to run end to end.
- Plaza coordinates are approximate; all data is simulated.
