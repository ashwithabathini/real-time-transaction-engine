"""Real-time transaction processing engine (local, stdlib-only build)."""

from .broker import InProcessBroker, KafkaBroker, Message, partition_for_key
from .consumer import ConsumerGroup
from .generator import generate_stream
from .processor import Outcome, TransactionProcessor, validate
from .state import InMemoryState, RedisState

__all__ = [
    "ConsumerGroup",
    "InMemoryState",
    "InProcessBroker",
    "KafkaBroker",
    "Message",
    "Outcome",
    "RedisState",
    "TransactionProcessor",
    "generate_stream",
    "partition_for_key",
    "validate",
]
