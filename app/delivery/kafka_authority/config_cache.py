"""Bounded, versioned configuration cache fed by Kafka (never SQL per message)."""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from threading import RLock
from time import monotonic
from uuid import UUID

from prometheus_client import Gauge, Counter

CONFIG_LAG = Gauge("relaygrid_config_cache_lag", "Configuration cache consumer lag")
CONFIG_REJECTED = Counter("relaygrid_config_updates_rejected_total", "Stale or invalid config updates", ("reason",))

@dataclass(frozen=True)
class EndpointConfig:
    tenant_id: UUID
    endpoint_id: UUID
    url: str
    event_types: frozenset[str]
    version: int
    enabled: bool = True
    rate_limit_per_second: int = 10
    max_attempts: int = 8
    signing_key_refs: tuple[str, ...] = ()
    rate_limit_burst: int = 10
    circuit_failure_threshold: int = 5
    circuit_open_seconds: int = 30

class ConfigurationCache:
    def __init__(self, *, max_entries: int = 10_000, max_age_seconds: float = 3600):
        self.max_entries = max_entries; self.max_age_seconds = max_age_seconds
        self._values: OrderedDict[UUID, tuple[EndpointConfig, float]] = OrderedDict()
        self._lock = RLock(); self.ready = False; self.last_offset = -1

    def apply(self, config: EndpointConfig, *, offset: int | None = None) -> bool:
        with self._lock:
            old = self._values.get(config.endpoint_id)
            if old and config.version <= old[0].version:
                CONFIG_REJECTED.labels("stale").inc(); return False
            self._values[config.endpoint_id] = (config, monotonic())
            self._values.move_to_end(config.endpoint_id)
            while len(self._values) > self.max_entries: self._values.popitem(last=False)
            if offset is not None: self.last_offset = max(self.last_offset, offset)
            self.ready = True
            return True

    def matching(self, tenant_id: UUID, event_type: str) -> tuple[EndpointConfig, ...]:
        now = monotonic(); result = []
        with self._lock:
            for endpoint_id, (config, inserted) in list(self._values.items()):
                if now - inserted > self.max_age_seconds:
                    del self._values[endpoint_id]; continue
                if config.tenant_id == tenant_id and config.enabled and event_type in config.event_types:
                    self._values.move_to_end(endpoint_id); result.append(config)
        return tuple(result)

    def remove(self, endpoint_id: UUID, version: int) -> bool:
        with self._lock:
            old = self._values.get(endpoint_id)
            if old and version > old[0].version: del self._values[endpoint_id]; return True
            CONFIG_REJECTED.labels("stale_delete").inc(); return False
