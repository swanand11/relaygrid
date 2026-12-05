from __future__ import annotations
import json
import time
from datetime import UTC, datetime
from threading import Event
from .contracts import TOPICS, canonical_json, kafka_key

class RetryConsumer:
    """Durable due-time retry dispatcher; no SQL polling or in-memory timers."""
    def __init__(self, bootstrap: str, group_id: str = "relaygrid-retry-scheduler-v2"):
        self.bootstrap, self.group_id = bootstrap, group_id

    def run(self, stop: Event) -> None:
        from kafka import KafkaConsumer, KafkaProducer
        consumer = KafkaConsumer(TOPICS["retries"], bootstrap_servers=self.bootstrap, group_id=self.group_id,
            enable_auto_commit=False, auto_offset_reset="earliest", max_poll_records=32)
        producer = KafkaProducer(bootstrap_servers=self.bootstrap, acks="all", retries=10, max_in_flight_requests_per_connection=1)
        try:
            while not stop.is_set():
                for _, records in consumer.poll(1000).items():
                    for record in records:
                        value = json.loads(record.value)
                        due = datetime.fromisoformat(value["next_attempt_at"])
                        # Sleep in bounded chunks, but do not dispatch early.
                        # A single one-second wait used to ignore a larger
                        # HTTP Retry-After value and create a retry storm.
                        while (remaining := (due - datetime.now(UTC)).total_seconds()) > 0:
                            stop.wait(min(remaining, 1.0))
                            if stop.is_set(): return
                        producer.send(TOPICS["intents"], key=kafka_key(value["tenant_id"], value["partition_key"], value["endpoint_id"]), value=canonical_json(value)).get(timeout=30)
                        consumer.commit()
        finally: consumer.close(); producer.close()
