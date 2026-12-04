"""Leased PostgreSQL outbox claims and at-least-once Kafka publication."""
from __future__ import annotations

import json
import logging
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Event
from typing import Protocol

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session, sessionmaker

from app.models.shared import Outbox

logger = logging.getLogger(__name__)


class Producer(Protocol):
    def send(self, topic: str, *, key: bytes, value: bytes, timeout: float) -> object: ...
    def close(self, timeout: float | None = None) -> None: ...


@dataclass(frozen=True)
class ClaimedOutbox:
    id: uuid.UUID
    tenant_id: uuid.UUID
    event_id: uuid.UUID
    message_type: str
    token: uuid.UUID


def claim_batch(factory: sessionmaker[Session], *, batch_size: int = 100,
                lease_seconds: int = 60) -> list[ClaimedOutbox]:
    if batch_size < 1 or lease_seconds < 1:
        raise ValueError("batch_size and lease_seconds must be positive")
    token = uuid.uuid4()
    now = datetime.now(UTC)
    with factory() as session, session.begin():
        rows = session.scalars(
            select(Outbox)
            .where(Outbox.published_at.is_(None))
            .where((Outbox.claim_token.is_(None)) | (Outbox.claim_expires_at <= now))
            .order_by(Outbox.created_at, Outbox.id)
            .limit(batch_size)
            .with_for_update(skip_locked=True)
        ).all()
        for row in rows:
            row.claim_token = token
            row.claim_expires_at = now + timedelta(seconds=lease_seconds)
        session.flush()
        claims = [ClaimedOutbox(row.id, row.tenant_id, row.event_id, row.message_type, token) for row in rows]
    return claims


def mark_published(factory: sessionmaker[Session], claim: ClaimedOutbox) -> bool:
    with factory() as session, session.begin():
        result = session.execute(
            update(Outbox).where(Outbox.id == claim.id, Outbox.published_at.is_(None),
                                 Outbox.claim_token == claim.token)
            .values(published_at=func.now(), claim_token=None, claim_expires_at=None)
        )
        return result.rowcount == 1


def release_claim(factory: sessionmaker[Session], claim: ClaimedOutbox) -> bool:
    with factory() as session, session.begin():
        result = session.execute(
            update(Outbox).where(Outbox.id == claim.id, Outbox.published_at.is_(None),
                                 Outbox.claim_token == claim.token)
            .values(claim_token=None, claim_expires_at=None)
        )
        return result.rowcount == 1


class OutboxPublisher:
    def __init__(self, factory: sessionmaker[Session], producer: Producer, *, topic: str,
                 batch_size: int = 100, lease_seconds: int = 60, poll_seconds: float = 1.0,
                 send_timeout: float = 10.0):
        self.factory = factory
        self.producer = producer
        self.topic = topic
        self.batch_size = batch_size
        self.lease_seconds = lease_seconds
        self.poll_seconds = poll_seconds
        self.send_timeout = send_timeout
        self.stop_event = Event()

    @staticmethod
    def message(claim: ClaimedOutbox) -> tuple[bytes, bytes]:
        value = json.dumps({"outbox_id": str(claim.id), "event_id": str(claim.event_id),
                            "tenant_id": str(claim.tenant_id), "message_type": claim.message_type},
                           separators=(",", ":")).encode()
        return str(claim.event_id).encode(), value

    def publish_claim(self, claim: ClaimedOutbox) -> bool:
        key, value = self.message(claim)
        try:
            # Producer.send must return only after broker acknowledgement.
            self.producer.send(self.topic, key=key, value=value, timeout=self.send_timeout)
        except Exception:
            logger.warning("Outbox Kafka publication failed", extra={"outbox_id": str(claim.id)})
            try:
                release_claim(self.factory, claim)
            except Exception:
                logger.warning("Outbox claim release failed", extra={"outbox_id": str(claim.id)})
            return False
        try:
            return mark_published(self.factory, claim)
        except Exception:
            # Leave claim for expiry. Kafka may have accepted it; retry retains IDs.
            logger.warning("Outbox publish acknowledgement could not be recorded", extra={"outbox_id": str(claim.id)})
            return False

    def run_once(self) -> int:
        claims = claim_batch(self.factory, batch_size=self.batch_size, lease_seconds=self.lease_seconds)
        if not claims:
            return 0
        # Submit the whole bounded claim batch before waiting for acknowledgements.
        # This preserves per-row acknowledgement/marking semantics while avoiding
        # serial broker round trips that limited publication to ~12 rows/sec.
        if not hasattr(self.producer, "send_async"):
            return sum(1 for claim in claims if self.publish_claim(claim))
        pending = []
        for claim in claims:
            key, value = self.message(claim)
            try:
                pending.append((claim, self.producer.send_async(self.topic, key=key, value=value)))
            except Exception:
                self._release_failed_claim(claim)
        published = 0
        for claim, future in pending:
            try:
                future.get(timeout=self.send_timeout)
                if mark_published(self.factory, claim):
                    published += 1
            except Exception:
                self._release_failed_claim(claim)
        return published

    def _release_failed_claim(self, claim: ClaimedOutbox) -> None:
        try:
            release_claim(self.factory, claim)
        except Exception:
            logger.warning("Outbox claim release failed", extra={"outbox_id": str(claim.id)})

    def run(self) -> None:
        backoff = self.poll_seconds
        while not self.stop_event.is_set():
            try:
                if self.producer is None:
                    self.producer = create_kafka_producer()
                count = self.run_once()
                backoff = self.poll_seconds if count else min(max(self.poll_seconds, backoff * 2), 30.0)
            except Exception:
                logger.warning("Outbox publisher iteration failed")
                backoff = min(max(self.poll_seconds, backoff * 2), 30.0)
            self.stop_event.wait(backoff)

    def stop(self) -> None:
        self.stop_event.set()

    def close(self) -> None:
        self.stop()
        if self.producer is not None:
            self.producer.close(timeout=self.send_timeout)


def create_kafka_producer() -> Producer:
    from kafka import KafkaProducer

    return KafkaProducerAdapter(
        KafkaProducer(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            acks="all", retries=10, max_in_flight_requests_per_connection=1,
            request_timeout_ms=int(float(os.getenv("KAFKA_DELIVERY_TIMEOUT", "30")) * 1000),
            delivery_timeout_ms=int(float(os.getenv("KAFKA_DELIVERY_TIMEOUT", "30")) * 1000),
            api_version_auto_timeout_ms=5000,
        )
    )


class KafkaProducerAdapter:
    """Adapt kafka-python's asynchronous future to the publisher's ack contract."""

    def __init__(self, producer) -> None:
        self._producer = producer

    def send(self, topic: str, *, key: bytes, value: bytes, timeout: float) -> object:
        future = self._producer.send(topic, key=key, value=value)
        return future.get(timeout=timeout)

    def send_async(self, topic: str, *, key: bytes, value: bytes) -> object:
        return self._producer.send(topic, key=key, value=value)

    def close(self, timeout: float | None = None) -> None:
        self._producer.close(timeout=timeout)
