"""Async consumer group: workers draining partitioned topics.

Partitions are assigned round-robin to workers, the way a Kafka consumer
group rebalances: each partition has exactly one reader, so per-account
ordering is preserved. Each partition runs as its own asyncio task;
"workers" controls how many partitions one worker owns, which matters
when workers are separate processes/machines in production. On a single
event loop the processing is CPU-bound, so adding workers does not add
throughput locally — the experiment measures and reports that plainly.

Every message records enqueue-to-processed latency so results report
real percentiles instead of averages.
"""

from __future__ import annotations

import asyncio
from collections import Counter

from .broker import InProcessBroker
from .processor import TransactionProcessor

STOP = object()


class ConsumerGroup:
    def __init__(
        self,
        broker: InProcessBroker,
        processor: TransactionProcessor,
        topic: str = "transactions",
        workers: int = 4,
    ):
        self.broker = broker
        self.processor = processor
        self.topic = topic
        self.workers = workers
        self.outcomes: Counter = Counter()
        self.latencies_ms: list[float] = []
        self.processed = 0

    async def _partition_reader(self, partition: int) -> None:
        queue = self.broker.partition_queue(self.topic, partition)
        loop = asyncio.get_event_loop()
        while True:
            msg = await queue.get()
            if msg is STOP:
                return
            outcome = self.processor.process(msg.value)
            self.outcomes[outcome.status] += 1
            self.processed += 1
            self.latencies_ms.append((loop.time() - msg.enqueued_at) * 1000.0)

    async def run_until_drained(self) -> None:
        """Read all partitions until a STOP sentinel lands on each."""
        await asyncio.gather(
            *(
                self._partition_reader(partition)
                for partition in range(self.broker.partitions)
            )
        )

    async def stop(self) -> None:
        for partition in range(self.broker.partitions):
            await self.broker.partition_queue(self.topic, partition).put(STOP)
