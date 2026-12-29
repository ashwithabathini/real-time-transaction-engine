"""Measure throughput, latency, and correctness of the engine locally.

What is real here: the asyncio consumer group, partitioning, validation,
idempotency, velocity checks, and aggregates all run for real.
What is a stand-in: the broker is in-process (Kafka-shaped, not Kafka)
and state is in-memory (Redis-shaped, not Redis). No Spark: the windowed
aggregation role is played by the processor's per-account aggregates.
Numbers below are therefore local single-machine measurements, useful for
correctness and order-of-magnitude headroom, not a production benchmark.

Two modes:
- Burst: produce the whole stream as fast as possible; measures max
  throughput and queueing latency under a backlog.
- Paced: produce at a fixed rate; measures steady-state latency, which
  is the number that matters for a "sub-second" claim.

Run: python3 run_experiment.py
Writes results/summary.json and prints the same numbers.
"""

from __future__ import annotations

import asyncio
import json
import statistics
import time
from pathlib import Path

from engine import (
    ConsumerGroup,
    InMemoryState,
    InProcessBroker,
    TransactionProcessor,
    generate_stream,
)

RESULTS = Path(__file__).parent / "results" / "summary.json"


def percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    rank = min(len(ordered) - 1, int(round(pct / 100.0 * (len(ordered) - 1))))
    return ordered[rank]


def summarize(group: ConsumerGroup, events: int, elapsed: float) -> dict:
    lat = group.latencies_ms
    return {
        "events": events,
        "processed": group.processed,
        "seconds": round(elapsed, 3),
        "events_per_second": round(events / elapsed),
        "events_per_hour": round(events / elapsed * 3600),
        "latency_ms": {
            "p50": round(percentile(lat, 50), 2),
            "p95": round(percentile(lat, 95), 2),
            "p99": round(percentile(lat, 99), 2),
            "max": round(max(lat), 2) if lat else 0.0,
            "mean": round(statistics.fmean(lat), 2) if lat else 0.0,
        },
        "outcomes": dict(sorted(group.outcomes.items())),
    }


async def burst_run(events: list[dict], partitions: int) -> dict:
    broker = InProcessBroker(partitions=partitions)
    group = ConsumerGroup(
        broker, TransactionProcessor(state=InMemoryState()), workers=partitions
    )
    started = time.perf_counter()
    task = asyncio.ensure_future(group.run_until_drained())
    for event in events:
        await broker.produce("transactions", event.get("account_id", "?"), event)
    await group.stop()
    await task
    result = summarize(group, len(events), time.perf_counter() - started)
    result["partitions"] = partitions
    return result


async def paced_run(events: list[dict], rate_per_second: int) -> dict:
    broker = InProcessBroker(partitions=8)
    group = ConsumerGroup(
        broker, TransactionProcessor(state=InMemoryState()), workers=8
    )
    task = asyncio.ensure_future(group.run_until_drained())
    started = time.perf_counter()
    batch = max(1, rate_per_second // 100)  # 10ms pacing ticks
    for i in range(0, len(events), batch):
        for event in events[i : i + batch]:
            await broker.produce(
                "transactions", event.get("account_id", "?"), event
            )
        target = started + (i + batch) / rate_per_second
        delay = target - time.perf_counter()
        if delay > 0:
            await asyncio.sleep(delay)
    await group.stop()
    await task
    result = summarize(group, len(events), time.perf_counter() - started)
    result["paced_rate_per_second"] = rate_per_second
    result["paced_rate_per_hour"] = rate_per_second * 3600
    return result


async def main() -> None:
    events, truth = generate_stream()
    print(f"Stream: {len(events)} events, planted truth: {truth}")

    burst = []
    for partitions in (1, 4, 8, 16):
        r = await burst_run(events, partitions)
        burst.append(r)
        print(
            f"burst partitions={partitions:2d}  {r['events_per_second']:,} events/sec "
            f"({r['events_per_hour']:,} events/hour)  "
            f"latency p50={r['latency_ms']['p50']}ms p99={r['latency_ms']['p99']}ms  "
            f"outcomes={r['outcomes']}"
        )

    paced = []
    for rate in (139, 1_000, 5_000, 20_000):
        sample = events[: min(20_000, rate * 10)]  # ~10s per paced run
        r = await paced_run(sample, rate)
        paced.append(r)
        print(
            f"paced rate={rate:,}/sec ({rate * 3600:,}/hour)  "
            f"latency p50={r['latency_ms']['p50']}ms "
            f"p95={r['latency_ms']['p95']}ms p99={r['latency_ms']['p99']}ms "
            f"max={r['latency_ms']['max']}ms"
        )

    summary = {
        "stream_events": len(events),
        "planted_truth": truth,
        "burst_runs": burst,
        "paced_runs": paced,
        "notes": (
            "Local single-machine measurement. In-process broker and "
            "in-memory state are Kafka/Redis stand-ins; see README. "
            "139/sec = 500K events/hour, the resume-scale reference rate."
        ),
    }
    RESULTS.parent.mkdir(exist_ok=True)
    RESULTS.write_text(json.dumps(summary, indent=2) + "\n")
    print(f"Wrote {RESULTS}")


if __name__ == "__main__":
    asyncio.run(main())
