"""Transaction processing: validation, dedupe, velocity checks, aggregates.

Every event goes through the same checks a production stream processor
would apply before data is trusted downstream:

1. Schema validation (required fields, types, sane amount/currency).
2. Idempotency claim in shared state, so at-least-once redelivery does
   not double-count.
3. Per-account velocity check inside a sliding window (a simple,
   explainable fraud signal).
4. Aggregate update (count and total per account).

Outcomes are explicit: accepted, duplicate, rejected (with reason), or
flagged (accepted but velocity-tripped). Nothing is silently dropped.
"""

from __future__ import annotations

from dataclasses import dataclass

from .state import InMemoryState

REQUIRED_FIELDS = ("txn_id", "account_id", "amount_cents", "currency", "ts")
SUPPORTED_CURRENCIES = {"USD", "EUR", "GBP", "INR"}
MAX_AMOUNT_CENTS = 10_000_000  # $100k ceiling for this stream


@dataclass
class Outcome:
    status: str  # accepted | duplicate | rejected | flagged
    reason: str = ""


def validate(event: dict) -> str | None:
    """Return a rejection reason, or None if the event is well-formed."""
    for name in REQUIRED_FIELDS:
        if name not in event:
            return f"missing_field:{name}"
    if not isinstance(event["txn_id"], str) or not event["txn_id"]:
        return "bad_txn_id"
    if not isinstance(event["account_id"], str) or not event["account_id"]:
        return "bad_account_id"
    amount = event["amount_cents"]
    if not isinstance(amount, int) or isinstance(amount, bool):
        return "bad_amount_type"
    if amount <= 0 or amount > MAX_AMOUNT_CENTS:
        return "amount_out_of_range"
    if event["currency"] not in SUPPORTED_CURRENCIES:
        return "unsupported_currency"
    if not isinstance(event["ts"], (int, float)):
        return "bad_timestamp"
    return None


class TransactionProcessor:
    def __init__(
        self,
        state: InMemoryState | None = None,
        velocity_limit: int = 20,
        velocity_window_seconds: float = 60.0,
    ):
        self.state = state or InMemoryState()
        self.velocity_limit = velocity_limit
        self.velocity_window_seconds = velocity_window_seconds

    def process(self, event: dict) -> Outcome:
        reason = validate(event)
        if reason is not None:
            return Outcome("rejected", reason)
        if not self.state.claim(event["txn_id"]):
            return Outcome("duplicate", "idempotency_key_seen")
        velocity = self.state.record_velocity(
            event["account_id"], self.velocity_window_seconds, event["ts"]
        )
        self.state.add_aggregate(event["account_id"], event["amount_cents"])
        if velocity > self.velocity_limit:
            return Outcome("flagged", f"velocity:{velocity}_in_window")
        return Outcome("accepted")
