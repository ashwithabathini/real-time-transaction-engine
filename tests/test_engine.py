import asyncio
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from engine import (  # noqa: E402
    ConsumerGroup,
    InMemoryState,
    InProcessBroker,
    TransactionProcessor,
    generate_stream,
    partition_for_key,
    validate,
)

GOOD = {
    "txn_id": "txn-1",
    "account_id": "acct-1",
    "amount_cents": 1299,
    "currency": "USD",
    "ts": 1_700_000_000,
}


def test_same_key_same_partition():
    parts = {partition_for_key("acct-42", 8) for _ in range(50)}
    assert len(parts) == 1
    assert 0 <= parts.pop() < 8


def test_validate_accepts_good_event():
    assert validate(dict(GOOD)) is None


def test_validate_rejects_malformed():
    assert validate({k: v for k, v in GOOD.items() if k != "amount_cents"})
    assert validate({**GOOD, "amount_cents": -5}) == "amount_out_of_range"
    assert validate({**GOOD, "amount_cents": 12.5}) == "bad_amount_type"
    assert validate({**GOOD, "currency": "XXX"}) == "unsupported_currency"
    assert validate({**GOOD, "txn_id": ""}) == "bad_txn_id"


def test_duplicate_processed_once():
    processor = TransactionProcessor()
    assert processor.process(dict(GOOD)).status == "accepted"
    assert processor.process(dict(GOOD)).status == "duplicate"
    agg = processor.state.aggregate("acct-1")
    assert agg == {"count": 1, "total_cents": 1299}


def test_velocity_flags_burst_on_event_time():
    processor = TransactionProcessor(velocity_limit=20)
    statuses = [
        processor.process(
            {**GOOD, "txn_id": f"t-{i}", "ts": GOOD["ts"] + i}
        ).status
        for i in range(30)
    ]
    assert statuses[:20] == ["accepted"] * 20
    assert statuses[20:] == ["flagged"] * 10


def test_velocity_window_slides():
    state = InMemoryState()
    for i in range(5):
        state.record_velocity("a", 60.0, event_ts=1000.0 + i)
    # An hour later the old events fall out of the window.
    assert state.record_velocity("a", 60.0, event_ts=1000.0 + 3600) == 1


def test_generator_plants_dirt():
    events, truth = generate_stream(n_events=5_000, seed=7)
    assert truth["duplicates"] > 0
    assert truth["malformed"] > 0
    assert truth["burst_events"] == 300
    assert len(events) == 5_300


def test_end_to_end_outcomes_match_truth():
    events, truth = generate_stream(n_events=10_000, seed=3)

    async def run():
        broker = InProcessBroker(partitions=8)
        group = ConsumerGroup(broker, TransactionProcessor(), workers=8)
        task = asyncio.ensure_future(group.run_until_drained())
        for event in events:
            await broker.produce(
                "transactions", event.get("account_id", "?"), event
            )
        await group.stop()
        await task
        return group

    group = asyncio.run(run())
    assert group.processed == len(events)
    assert group.outcomes["duplicate"] == truth["duplicates"]
    assert group.outcomes["rejected"] == truth["malformed"]
    # 5 burst accounts x (60 events - 20 limit) flagged.
    assert group.outcomes["flagged"] == 200
    assert sum(group.outcomes.values()) == len(events)
    assert all(lat >= 0 for lat in group.latencies_ms)


def test_per_account_ordering_preserved():
    async def run():
        broker = InProcessBroker(partitions=8)
        seen = []

        class RecordingProcessor(TransactionProcessor):
            def process(self, event):
                seen.append((event["account_id"], event["seq"]))
                return super().process(event)

        group = ConsumerGroup(broker, RecordingProcessor(), workers=8)
        task = asyncio.ensure_future(group.run_until_drained())
        for seq in range(200):
            await broker.produce(
                "transactions",
                "acct-ordered",
                {**GOOD, "txn_id": f"o-{seq}", "account_id": "acct-ordered",
                 "seq": seq, "ts": GOOD["ts"] + seq * 3600},
            )
        await group.stop()
        await task
        return seen

    seen = asyncio.run(run())
    assert [seq for _, seq in seen] == list(range(200))
