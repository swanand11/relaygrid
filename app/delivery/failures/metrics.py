"""Low-cardinality failure-management metric adapters."""
from __future__ import annotations

from typing import Protocol

from prometheus_client import REGISTRY, Counter, Histogram


class FailureMetrics(Protocol):
    def record(self, metric: str, *, value: float = 1.0, outcome: str | None = None) -> None: ...


# Metric and outcome are bounded internal enums/reason codes; identifiers such as
# delivery, tenant, endpoint, event, and partition are deliberately not labels.
_EVENTS = Counter(
    "relaygrid_failure_management_events_total",
    "Failure management decisions and transitions",
    labelnames=("metric", "outcome"),
)
_SECONDS = Histogram(
    "relaygrid_failure_management_seconds",
    "Failure-management delays and cooldown windows in seconds",
    labelnames=("metric", "outcome"),
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300, 3600),
)


class PrometheusFailureMetrics:
    """Prometheus implementation with labels restricted to bounded policy values."""

    def __init__(self, registry=REGISTRY) -> None:
        # Module-level collectors register once; optionally register them in a
        # caller-provided registry for an isolated scrape endpoint or test.
        if registry is not REGISTRY:
            registry.register(_EVENTS)
            registry.register(_SECONDS)

    def record(self, metric: str, *, value: float = 1.0, outcome: str | None = None) -> None:
        label_outcome = outcome or "none"
        if metric.endswith("_seconds"):
            _SECONDS.labels(metric, label_outcome).observe(max(0.0, value))
        else:
            _EVENTS.labels(metric, label_outcome).inc(max(0.0, value))
