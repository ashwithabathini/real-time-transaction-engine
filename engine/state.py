"""Distributed-state abstraction (the Redis role in the architecture).

The engine needs three things from shared state:
- idempotency keys, so a redelivered transaction is processed once;
- per-account velocity counters inside a sliding window;
- per-account running aggregates (count, total) for downstream reads.

`InMemoryState` implements that contract locally with TTL expiry. It is a
stand-in for Redis: same operations (set-if-absent with TTL, counters,
hash-like aggregates), none of the distribution. `RedisState` shows the
adapter shape behind REDIS_URL and is not exercised here.
"""

from __future__ import annotations

import os
import time
from collections import defaultdict, deque


class InMemoryState:
    def __init__(self):
        self._seen: dict[str, float] = {}  # idempotency key -> expiry
        self._velocity: dict[str, deque] = defaultdict(deque)  # account -> timestamps
        self._aggregates: dict[str, dict] = defaultdict(
            lambda: {"count": 0, "total_cents": 0}
        )

    def claim(self, idempotency_key: str, ttl_seconds: float = 3600.0) -> bool:
        """Set-if-absent. True if this caller won the claim (first sight)."""
        now = time.monotonic()
        expiry = self._seen.get(idempotency_key)
        if expiry is not None and expiry > now:
            return False
        self._seen[idempotency_key] = now + ttl_seconds
        return True

    def record_velocity(
        self, account_id: str, window_seconds: float, event_ts: float
    ) -> int:
        """Record one event; return count inside the event-time window.

        Event time, not wall clock: a replayed or bursty stream must be
        judged by when transactions happened, not when we processed them.
        """
        dq = self._velocity[account_id]
        dq.append(event_ts)
        cutoff = event_ts - window_seconds
        while dq and dq[0] < cutoff:
            dq.popleft()
        return len(dq)

    def add_aggregate(self, account_id: str, amount_cents: int) -> dict:
        agg = self._aggregates[account_id]
        agg["count"] += 1
        agg["total_cents"] += amount_cents
        return dict(agg)

    def aggregate(self, account_id: str) -> dict:
        return dict(self._aggregates.get(account_id, {"count": 0, "total_cents": 0}))

    def seen_count(self) -> int:
        return len(self._seen)


class RedisState:
    """Adapter stub for Redis/Redis Cluster. Not exercised in this repo."""

    def __init__(self, url: str | None = None):
        self.url = url or os.environ.get("REDIS_URL", "")
        if not self.url:
            raise RuntimeError(
                "RedisState needs REDIS_URL set; use InMemoryState locally."
            )
        raise NotImplementedError(
            "Redis adapter is a deployment stub in this repo; "
            "map claim->SET NX EX, velocity->sorted set, aggregates->hash."
        )
