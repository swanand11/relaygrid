from __future__ import annotations
import json, logging, os, time
from datetime import UTC, datetime
from uuid import UUID

from .config_cache import ConfigurationCache
from .contracts import EventEnvelope, DeliveryIntent, TOPICS, canonical_json, kafka_key

logger = logging.getLogger(__name__)

class FanoutConsumer:
    """Kafka event consumer. Each intent is acknowledged before the input offset."""
    def __init__(self, cache: ConfigurationCache, *, bootstrap: str | None = None,
                 group_id: str = "relaygrid-fanout-v2", events_topic: str = TOPICS["events"],
                 intents_topic: str = TOPICS["intents"]):
        self.cache = cache; self.bootstrap = bootstrap or os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
        self.group_id = group_id; self.events_topic = events_topic; self.intents_topic = intents_topic

    @staticmethod
    def parse_event(value: bytes) -> EventEnvelope:
        raw = json.loads(value); required = ("event_id", "producer_event_id", "tenant_id", "partition_key", "sequence_no", "event_type", "payload", "occurred_at", "accepted_at", "correlation_id")
        if raw.get("schema_version") != 2 or any(key not in raw for key in required): raise ValueError("invalid event envelope")
        return EventEnvelope(UUID(raw["event_id"]), raw["producer_event_id"], UUID(raw["tenant_id"]), raw["partition_key"], int(raw["sequence_no"]), raw["event_type"], raw["payload"], datetime.fromisoformat(raw["occurred_at"]), datetime.fromisoformat(raw["accepted_at"]), raw["correlation_id"])

    def run(self, stop_event) -> None:
        from kafka import KafkaConsumer, KafkaProducer
        consumer = KafkaConsumer(self.events_topic, bootstrap_servers=self.bootstrap, group_id=self.group_id, enable_auto_commit=False, auto_offset_reset="earliest", max_poll_records=32)
        producer = KafkaProducer(bootstrap_servers=self.bootstrap, acks="all", retries=10, max_in_flight_requests_per_connection=1)
        try:
            while not stop_event.is_set():
                for partition, records in consumer.poll(1000).items():
                    for record in records:
                        try:
                            event = self.parse_event(record.value)
                            if not self.cache.ready:
                                raise RuntimeError("configuration cache is not ready")
                            configs = self.cache.matching(event.tenant_id, event.event_type)
                            futures = []
                            for config in configs:
                                intent = DeliveryIntent.for_event(event, config.endpoint_id, str(config.version))
                                futures.append(producer.send(self.intents_topic, key=kafka_key(event.tenant_id, event.partition_key, config.endpoint_id), value=canonical_json(intent.to_dict())))
                            for future in futures: future.get(timeout=30)
                            consumer.commit()
                        except ValueError as exc:
                            # Invalid records are durable quarantine inputs, never silently discarded.
                            producer.send(TOPICS["invalid"], key=record.key or b"invalid", value=canonical_json({"source_topic": record.topic, "partition": record.partition, "offset": record.offset, "error": str(exc), "value": record.value.decode(errors="replace")})).get(timeout=30)
                            consumer.commit()
                        except Exception:
                            logger.exception("fan-out failed; input offset remains uncommitted")
                            consumer.seek(partition, record.offset)
                            time.sleep(1)
                            break
        finally: consumer.close(); producer.close()
