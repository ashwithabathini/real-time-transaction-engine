"""Partitioned message broker abstraction.

The default implementation is an in-process asyncio broker that mirrors the
parts of Kafka this engine relies on: topics split into partitions, a key
hashes to a partition so all events for one account stay ordered, each
partition is an append-only log with offsets, and consumers read in order.

It is a local stand-in, not Kafka: no replication, no persistence, no
network. `KafkaBroker` below shows the adapter shape for a real deployment
(behind the KAFKA_BOOTSTRAP env var) but is not exercised here because no
Kafka cluster is available in this repo's environment.
"""

from __future__ import annotations

import asyncio
import hashlib
import os
from dataclasses import dataclass, field


@dataclass
class Message:
    topic: str
    partition: int
    offset: int
    key: str
    value: dict
    enqueued_at: float = 0.0  # loop time, set by the broker on produce


def partition_for_key(key: str, partitions: int) -> int:
    digest = hashlib.md5(key.encode()).digest()
    return int.from_bytes(digest[:4], "big") % partitions


class InProcessBroker:
    """Kafka-shaped local broker: partitioned, ordered, offset-based."""

    def __init__(self, partitions: int = 8):
        self.partitions = partitions
        self._queues: dict[str, list[asyncio.Queue]] = {}
        self._offsets: dict[tuple[str, int], int] = {}

    def _topic(self, topic: str) -> list[asyncio.Queue]:
        if topic not in self._queues:
            self._queues[topic] = [asyncio.Queue() for _ in range(self.partitions)]
        return self._queues[topic]

    async def produce(self, topic: str, key: str, value: dict) -> Message:
        queues = self._topic(topic)
        partition = partition_for_key(key, self.partitions)
        offset_key = (topic, partition)
        offset = self._offsets.get(offset_key, 0)
        self._offsets[offset_key] = offset + 1
        msg = Message(
            topic=topic,
            partition=partition,
            offset=offset,
            key=key,
            value=value,
            enqueued_at=asyncio.get_event_loop().time(),
        )
        await queues[partition].put(msg)
        return msg

    def partition_queue(self, topic: str, partition: int) -> asyncio.Queue:
        return self._topic(topic)[partition]

    def produced_count(self, topic: str) -> int:
        return sum(
            count for (t, _), count in self._offsets.items() if t == topic
        )


class KafkaBroker:
    """Adapter stub for a real Kafka deployment.

    Not exercised in this repo (no cluster available). In production this
    wraps aiokafka's producer/consumer with the same produce/partition
    contract; the engine code does not change.
    """

    def __init__(self, bootstrap: str | None = None):
        self.bootstrap = bootstrap or os.environ.get("KAFKA_BOOTSTRAP", "")
        if not self.bootstrap:
            raise RuntimeError(
                "KafkaBroker needs KAFKA_BOOTSTRAP set; "
                "use InProcessBroker for local runs."
            )
        raise NotImplementedError(
            "Kafka adapter is a deployment stub in this repo; "
            "wire aiokafka here when a cluster is available."
        )
