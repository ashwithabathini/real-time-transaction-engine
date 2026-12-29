# Real-Time Transaction Processing Engine

A concurrent transaction stream processor in Python (asyncio): partitioned
ingestion, schema validation, idempotent processing, per-account velocity
checks, and running aggregates, with measured throughput and latency.

Built by Ashwitha Bathini. Collaborator: Shajahan Mohammed, engineering
review and validation.

## Architecture

```
producer ──► partitioned broker ──► consumer group ──► processor ──► aggregates
                  │                       │                │
             key = account_id      one reader per     validation,
             (ordering per         partition          dedupe, velocity
              account)                                │
                                                 shared state
                                            (idempotency keys,
                                             velocity windows,
                                             per-account totals)
```

- **Broker** (`engine/broker.py`): topics split into partitions; an
  account key hashes to one partition, so events for an account are
  processed in order while different accounts flow in parallel.
- **Consumer group** (`engine/consumer.py`): one async reader per
  partition, recording enqueue-to-processed latency per message.
- **Processor** (`engine/processor.py`): schema validation, idempotency
  claim, event-time velocity check (flag past 20 transactions/minute for
  one account), aggregate update. Outcomes are explicit: accepted,
  duplicate, rejected with reason, or flagged. Nothing is silently
  dropped.
- **Shared state** (`engine/state.py`): idempotency keys with TTL,
  sliding velocity windows, per-account count/total aggregates.

## What is real, what is a stand-in

Honest labelling, because the resume version of this system runs on
Kafka, Spark, and Redis:

- **Real here:** the asyncio consumer group, partitioning and ordering,
  validation, dedupe, velocity logic, aggregates, and all measurements.
- **Stand-ins:** the broker is in-process and Kafka-shaped (partitions,
  offsets, key hashing), not Kafka: no replication, persistence, or
  network. State is in-memory and Redis-shaped (set-if-absent with TTL,
  counters, aggregates), not Redis Cluster. There is no Spark; the
  windowed-aggregation role is played by the processor's per-account
  aggregates. `KafkaBroker` and `RedisState` adapter stubs show where
  the real clients plug in behind `KAFKA_BOOTSTRAP` / `REDIS_URL`.
- **Data:** synthetic, seeded, with planted dirt: ~2% exact duplicates
  (at-least-once redelivery), ~1% malformed events, and 5 velocity-burst
  accounts.

So the numbers below are local single-machine measurements. They show
correctness and order-of-magnitude headroom, not production performance.

## Measured results

Stream: 60,300 events. Planted truth: 1,187 duplicates, 640 malformed,
300 burst events. Reproduce with `python3 run_experiment.py`
(writes `results/summary.json`).

**Correctness (every run):** outcomes matched planted truth exactly:
58,273 accepted, 1,187 duplicates caught, 640 malformed rejected, and
200 flagged (5 burst accounts × 40 events past the velocity limit).

**Burst throughput** (whole stream produced as fast as possible):

| Partitions | Events/sec | Events/hour | Latency p50 | Latency p99 |
|---|---|---|---|---|
| 1 | 122,762 | 441,942,034 | 252 ms | 264 ms |
| 4 | 127,742 | 459,870,811 | 241 ms | 397 ms |
| 8 | 124,751 | 449,105,171 | 242 ms | 433 ms |
| 16 | 119,772 | 431,179,471 | 249 ms | 462 ms |

Partition count barely matters locally because processing is CPU-bound
on one event loop; partitions pay off when consumers are separate
processes or machines. Burst latency is queueing delay under a 60k
backlog, which is why the paced runs matter more:

**Steady-state latency** (paced producer):

| Rate | Events/hour | Latency p50 | Latency p99 | Max |
|---|---|---|---|---|
| 139/sec | 500,400 | 0.05 ms | 0.11 ms | 0.22 ms |
| 1,000/sec | 3,600,000 | 0.10 ms | 0.21 ms | 0.75 ms |
| 5,000/sec | 18,000,000 | 0.27 ms | 0.48 ms | 0.71 ms |
| 20,000/sec | 72,000,000 | 0.81 ms | 1.51 ms | 2.35 ms |

At 500K events/hour (139/sec) the engine is essentially idle; it holds
sub-second latency with three orders of magnitude to spare locally. The
real system spends that headroom on network, replication, and
exactly-once bookkeeping that this local build deliberately omits.

## Run it

```bash
python3 run_experiment.py        # throughput + latency + correctness
python3 -m pytest -q             # 9 tests
```

Standard library only. No services, no API keys.

## Limitations

- In-process broker and in-memory state: no durability, replication,
  rebalancing, or cross-machine scaling is demonstrated.
- Velocity rule is a simple count window, not a fraud model.
- Aggregates are in-memory totals, not a queryable store.
- Latency is enqueue-to-processed inside one process; it excludes
  producer network time and downstream writes.
