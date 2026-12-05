from __future__ import annotations
import json
import logging
from threading import Event
from uuid import UUID
from .config_cache import ConfigurationCache, EndpointConfig
from .contracts import TOPICS

logger = logging.getLogger(__name__)

class ConfigConsumer:
    def __init__(self, cache: ConfigurationCache, bootstrap: str, group_id: str = "relaygrid-config-cache-v2"):
        self.cache, self.bootstrap, self.group_id = cache, bootstrap, group_id

    def run(self, stop: Event) -> None:
        from kafka import KafkaConsumer
        consumer = KafkaConsumer(TOPICS["config"], bootstrap_servers=self.bootstrap, group_id=self.group_id,
                                 enable_auto_commit=False, auto_offset_reset="earliest", max_poll_records=100)
        try:
            while not stop.is_set():
                for _, records in consumer.poll(1000).items():
                    for record in records:
                        value = json.loads(record.value)
                        config = EndpointConfig(tenant_id=UUID(value["tenant_id"]), endpoint_id=UUID(value["endpoint_id"]),
                            url=value["url"], event_types=frozenset(value.get("event_types", [])), version=int(value["version"]),
                            enabled=bool(value.get("enabled", True)), rate_limit_per_second=int(value.get("rate_limit_per_second", 10)),
                            max_attempts=int(value.get("max_attempts", 8)), signing_key_refs=tuple(value.get("signing_key_refs", [])),
                            rate_limit_burst=int(value.get("rate_limit_burst", 10)), circuit_failure_threshold=int(value.get("circuit_failure_threshold", 5)), circuit_open_seconds=int(value.get("circuit_open_seconds", 30)))
                        self.cache.apply(config, offset=record.offset)
                    consumer.commit()
        finally:
            consumer.close()
