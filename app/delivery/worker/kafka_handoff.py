"""Kafka wake-up consumer; PostgreSQL remains the durable work queue."""
from __future__ import annotations

import json
import logging
import threading
from collections.abc import Callable
from uuid import UUID

from prometheus_client import Counter
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from app.delivery.worker.config import WorkerConfig
from app.models.shared import Delivery, Event

logger = logging.getLogger(__name__)
KAFKA_NOTIFICATIONS = Counter(
    "relaygrid_kafka_notifications_total",
    "Outbox notifications durably resolved by delivery workers",
    ("result",),
)


def locate_durable_deliveries(factory: sessionmaker[Session], value: bytes) -> tuple[UUID, ...]:
    """Validate the outbox envelope and resolve its deliveries from PostgreSQL."""
    try:
        message = json.loads(value)
        event_id = UUID(message["event_id"])
        tenant_id = UUID(message["tenant_id"])
        UUID(message["outbox_id"])
        if message["message_type"] != "EVENT_ACCEPTED":
            raise ValueError("unsupported outbox message type")
    except (UnicodeDecodeError, json.JSONDecodeError, KeyError, TypeError, ValueError) as exc:
        raise ValueError("invalid outbox notification") from exc

    with factory() as session:
        event = session.scalar(select(Event.id).where(
            Event.id == event_id, Event.tenant_id == tenant_id,
        ))
        if event is None:
            # Do not acknowledge a notification whose durable source is absent.
            raise LookupError(f"event {event_id} is not durable for tenant {tenant_id}")
        return tuple(session.scalars(
            select(Delivery.id).where(Delivery.event_id == event_id).order_by(Delivery.id)
        ).all())


class KafkaDeliveryHandoff:
    """Consume notifications and acknowledge only after PostgreSQL lookup.

    Scheduler polling remains authoritative and continuously recovers work from
    PostgreSQL. Kafka is a wake-up/handoff signal, so duplicate notifications
    merely repeat this read and cannot create or claim duplicate deliveries.
    """

    def __init__(
        self,
        factory: sessionmaker[Session],
        config: WorkerConfig,
        *,
        on_processed: Callable[[UUID, tuple[UUID, ...]], None] | None = None,
    ) -> None:
        self.factory = factory
        self.config = config
        self.on_processed = on_processed
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self.run, name="kafka-delivery-handoff", daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()

    def join(self, timeout: float | None = None) -> None:
        if self._thread is not None:
            self._thread.join(timeout)

    def run(self) -> None:
        from kafka import KafkaConsumer
        from kafka.structs import OffsetAndMetadata, TopicPartition

        backoff = 1.0
        while not self._stop.is_set():
            consumer = None
            try:
                consumer = KafkaConsumer(
                    self.config.kafka_topic,
                    bootstrap_servers=self.config.kafka_bootstrap_servers.split(","),
                    group_id=self.config.kafka_group_id,
                    enable_auto_commit=False,
                    auto_offset_reset="earliest",
                    consumer_timeout_ms=1000,
                    max_poll_records=1,
                )
                logger.info("Kafka delivery handoff connected", extra={"topic": self.config.kafka_topic})
                backoff = 1.0
                while not self._stop.is_set():
                    records = consumer.poll(timeout_ms=1000, max_records=1)
                    for partition, messages in records.items():
                        for message in messages:
                            offsets = {TopicPartition(partition.topic, partition.partition):
                                       OffsetAndMetadata(message.offset + 1, None, -1)}
                            try:
                                event_id = UUID(json.loads(message.value)["event_id"])
                            except (ValueError, TypeError, KeyError, json.JSONDecodeError):
                                # A malformed/stale notification must not pin a
                                # partition forever. Kafka is only a wake-up
                                # signal; the durable PostgreSQL rows remain
                                # authoritative, so acknowledge this envelope
                                # and continue with later offsets.
                                consumer.commit(offsets=offsets)
                                KAFKA_NOTIFICATIONS.labels("malformed").inc()
                                logger.warning(
                                    "Malformed Kafka notification acknowledged",
                                    extra={"topic": partition.topic, "partition": partition.partition,
                                           "offset": message.offset},
                                )
                                continue
                            try:
                                delivery_ids = locate_durable_deliveries(self.factory, message.value)
                                result = "resolved"
                            except LookupError:
                                # A notification without its durable source has no
                                # work to hand off; acknowledge it so it cannot
                                # block later offsets in this partition.
                                delivery_ids = ()
                                result = "orphan"
                                logger.warning(
                                    "Kafka notification has no durable event; acknowledging orphan",
                                    extra={"event_id": str(event_id), "offset": message.offset},
                                )
                            consumer.commit(offsets=offsets)
                            KAFKA_NOTIFICATIONS.labels(result).inc()
                            if self.on_processed is not None:
                                self.on_processed(event_id, delivery_ids)
                            logger.info(
                                "Kafka notification handed to PostgreSQL scheduler",
                                extra={"event_id": str(event_id),
                                       "delivery_count": len(delivery_ids), "offset": message.offset},
                            )
            except Exception:
                if not self._stop.is_set():
                    logger.exception("Kafka delivery handoff unavailable; PostgreSQL polling continues")
                    self._stop.wait(backoff)
                    backoff = min(backoff * 2, 30.0)
            finally:
                if consumer is not None:
                    try:
                        consumer.close(timeout_ms=2000)
                    except Exception:
                        logger.debug("Kafka consumer close failed", exc_info=True)
