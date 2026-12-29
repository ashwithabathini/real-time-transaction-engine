"""Seeded synthetic transaction stream.

The stream is synthetic and labelled as such. It plants the three kinds
of dirt a real stream carries so the processor's checks are exercised:
exact duplicates (at-least-once redelivery), malformed events (missing
fields, bad amounts, unsupported currency), and velocity bursts (one
account transacting far faster than the limit).
"""

from __future__ import annotations

import random

CURRENCIES = ["USD", "USD", "USD", "EUR", "GBP", "INR"]


def generate_stream(
    n_events: int = 60_000,
    n_accounts: int = 2_000,
    duplicate_rate: float = 0.02,
    malformed_rate: float = 0.01,
    burst_accounts: int = 5,
    seed: int = 42,
) -> tuple[list[dict], dict]:
    """Return (events, planted_truth) where truth counts what was planted."""
    rng = random.Random(seed)
    accounts = [f"acct-{i:05d}" for i in range(n_accounts)]
    events: list[dict] = []
    clean: list[dict] = []
    truth = {"duplicates": 0, "malformed": 0, "burst_events": 0}

    for i in range(n_events):
        event = {
            "txn_id": f"txn-{seed}-{i:07d}",
            "account_id": rng.choice(accounts),
            "amount_cents": rng.randint(100, 50_000),
            "currency": rng.choice(CURRENCIES),
            "ts": 1_700_000_000 + i,
        }
        roll = rng.random()
        if roll < malformed_rate:
            kind = rng.choice(["missing", "bad_amount", "bad_currency"])
            if kind == "missing":
                event.pop("amount_cents")
            elif kind == "bad_amount":
                event["amount_cents"] = -500
            else:
                event["currency"] = "XXX"
            truth["malformed"] += 1
            events.append(event)
        elif roll < malformed_rate + duplicate_rate and events:
            # Redeliver an earlier well-formed event verbatim.
            original = rng.choice(clean[-500:])
            events.append(dict(original))
            truth["duplicates"] += 1
        else:
            events.append(event)
            clean.append(event)

    # Velocity bursts: a few accounts firing far past the per-minute limit.
    for b in range(burst_accounts):
        for j in range(60):
            events.append(
                {
                    "txn_id": f"txn-{seed}-burst-{b}-{j:03d}",
                    "account_id": f"acct-burst-{b}",
                    "amount_cents": rng.randint(100, 5_000),
                    "currency": "USD",
                    "ts": 1_700_000_000 + n_events + j,
                }
            )
            truth["burst_events"] += 1

    return events, truth
