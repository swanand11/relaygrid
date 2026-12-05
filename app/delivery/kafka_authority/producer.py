from __future__ import annotations
import os
from typing import Any, Protocol
from .contracts import canonical_json

class Producer(Protocol):
    def send(self, topic: str, *, key: bytes, value: bytes, timeout: float) -> Any: ...

def create_authoritative_producer() -> Producer:
    from kafka import KafkaProducer
    return KafkaProducerAdapter(KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
        acks="all", enable_idempotence=True, retries=int(os.getenv("KAFKA_PRODUCER_RETRIES", "10")),
        # kafka-python requires one in-flight request when idempotence is
        # enabled; this is the producer's duplicate-ordering guarantee.
        max_in_flight_requests_per_connection=1,
        request_timeout_ms=int(os.getenv("KAFKA_REQUEST_TIMEOUT_MS", "30000")),
        delivery_timeout_ms=int(os.getenv("KAFKA_DELIVERY_TIMEOUT_MS", "60000")),
    ))

class KafkaProducerAdapter:
    def __init__(self, producer): self._producer = producer
    def send(self, topic: str, *, key: bytes, value: bytes, timeout: float):
        return self._producer.send(topic, key=key, value=value).get(timeout=timeout)
    def close(self, timeout=None): self._producer.close(timeout=timeout)

def publish_durable(producer: Producer, topic: str, key: bytes, value: dict[str, Any], timeout: float = 30) -> Any:
    """Return only after Kafka acknowledgement; callers must not 202 on exception."""
    return producer.send(topic, key=key, value=canonical_json(value), timeout=timeout)
