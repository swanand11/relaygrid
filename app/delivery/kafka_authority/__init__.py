"""Kafka-authoritative delivery-plane primitives.

These modules are deliberately independent of SQLAlchemy. PostgreSQL may project
their output, but cannot be needed to claim work or advance delivery state.
"""

from .contracts import TOPICS, EventEnvelope, DeliveryIntent, DeliveryResult
from .state import DeliveryState, StateTransition, transition

__all__ = ["TOPICS", "EventEnvelope", "DeliveryIntent", "DeliveryResult", "DeliveryState", "StateTransition", "transition"]
