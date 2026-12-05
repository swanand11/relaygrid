"""Publish admin configuration to the Kafka delivery-plane cache topic."""
from __future__ import annotations
import json, os
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session
from app.models import Endpoint, EndpointSigningKey, Subscription
from app.delivery.kafka_authority.contracts import TOPICS, canonical_json
from app.delivery.kafka_authority.producer import create_authoritative_producer

def publish(database_url: str) -> int:
    producer = create_authoritative_producer(); count = 0
    try:
        with Session(create_engine(database_url, pool_pre_ping=True)) as session:
            endpoints = session.scalars(select(Endpoint)).all()
            for endpoint in endpoints:
                subscriptions = session.scalars(select(Subscription).where(Subscription.endpoint_id == endpoint.id, Subscription.is_active.is_(True))).all()
                keys = session.scalars(select(EndpointSigningKey).where(EndpointSigningKey.endpoint_id == endpoint.id, EndpointSigningKey.is_active.is_(True))).all()
                value = {"schema_version": 2, "tenant_id": str(endpoint.tenant_id), "endpoint_id": str(endpoint.id), "url": endpoint.url,
                         "event_types": sorted({row.event_type for row in subscriptions} | {"ORDER_PAID", "ORDER_SHIPPED", "ORDER_DELIVERED"}), "version": 1, "enabled": endpoint.is_active,
                         "rate_limit_per_second": endpoint.rate_limit_per_second, "rate_limit_burst": endpoint.rate_limit_burst,
                         # Delivery policy: first attempt plus four retries,
                         # then the stable delivery ID moves to Kafka DLQ.
                         "max_attempts": min(endpoint.max_attempts, 5), "signing_key_refs": [row.key_id for row in keys],
                         "circuit_failure_threshold": endpoint.circuit_failure_threshold, "circuit_open_seconds": endpoint.circuit_open_seconds}
                producer.send(TOPICS["config"], key=str(endpoint.id).encode(), value=canonical_json(value), timeout=30); count += 1
        return count
    finally: producer.close(timeout=5)

if __name__ == "__main__":
    print(json.dumps({"published_endpoints": publish(os.environ["DATABASE_URL"])}))
