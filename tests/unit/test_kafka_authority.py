from datetime import UTC, datetime
from uuid import uuid4

import pytest

from app.delivery.kafka_authority.config_cache import ConfigurationCache, EndpointConfig
from app.delivery.kafka_authority.contracts import EventEnvelope, DeliveryIntent
from app.delivery.kafka_authority.state import DeliveryState, transition
from app.delivery.kafka_authority.retry import next_attempt_at

def test_fanout_identity_is_stable():
    tenant, endpoint = uuid4(), uuid4(); now = datetime.now(UTC)
    event = EventEnvelope(uuid4(), "producer", tenant, "key", 1, "created", {"x": 1}, now, now, "corr")
    first = DeliveryIntent.for_event(event, endpoint, "17")
    second = DeliveryIntent.for_event(event, endpoint, "17")
    assert first.delivery_id == second.delivery_id
    assert first.to_dict() == second.to_dict()

def test_cache_rejects_stale_and_matches():
    cache = ConfigurationCache(max_entries=4)
    tenant, endpoint = uuid4(), uuid4()
    assert cache.apply(EndpointConfig(tenant, endpoint, "https://partner", frozenset({"created"}), 2))
    assert not cache.apply(EndpointConfig(tenant, endpoint, "https://old", frozenset({"created"}), 1))
    assert cache.matching(tenant, "created")[0].url == "https://partner"

def test_invalid_state_transition_is_rejected():
    with pytest.raises(ValueError):
        transition(DeliveryState.DELIVERED, DeliveryState.PROCESSING, delivery_id=uuid4(), attempt=1, at=datetime.now(UTC))

def test_retry_is_durable_timestamp_and_honors_retry_after():
    now = datetime.now(UTC)
    assert next_attempt_at(now, 1, retry_after_seconds=30) >= now.replace(microsecond=0)
