"""Low-cardinality Prometheus metrics shared across delivery components."""
from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram

ACTIVE_WORKER = Gauge("relaygrid_worker_active", "Whether this worker process is active")
WORKER_READY = Gauge("relaygrid_worker_ready", "Whether this worker is ready")
IN_FLIGHT = Gauge("relaygrid_worker_in_flight", "Currently active delivery executions")
AVAILABLE_SLOTS = Gauge("relaygrid_worker_available_slots", "Available delivery execution slots")
CLAIMS = Counter("relaygrid_worker_claims_total", "Worker claim outcomes", ("outcome",))
SCHEDULER_WAIT = Histogram(
    "relaygrid_worker_scheduler_wait_seconds", "Time spent scheduling one delivery",
    buckets=(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5),
)
EXECUTIONS = Counter("relaygrid_worker_executions_total", "Worker execution outcomes", ("outcome",))
EXECUTION_SECONDS = Histogram(
    "relaygrid_worker_execution_seconds", "End-to-end delivery execution duration",
    buckets=(.01, .05, .1, .25, .5, 1, 2.5, 5, 10, 20, 30, 60),
)
LEASE_RENEWALS = Counter("relaygrid_worker_lease_renewals_total", "Delivery lease renewals", ("outcome",))
RECOVERIES = Counter("relaygrid_worker_expired_leases_recovered_total", "Expired leases recovered")
RECOVERY_SECONDS = Histogram("relaygrid_worker_recovery_seconds", "Expired lease scan duration")
DB_ERRORS = Counter("relaygrid_worker_database_errors_total", "Worker database operation failures", ("operation",))
STARTUP_SECONDS = Histogram("relaygrid_worker_startup_seconds", "Worker dependency initialization duration")
SHUTDOWN_SECONDS = Histogram("relaygrid_worker_shutdown_seconds", "Worker graceful shutdown duration")
TENANT_SELECTED = Counter(
    "relaygrid_worker_tenant_selected_total",
    "Delivery intents selected by the weighted-fair scheduler",
    ("tenant",),
)
TENANT_DELIVERIES = Counter(
    "relaygrid_worker_tenant_deliveries_total",
    "Delivery outcomes by tenant",
    ("tenant", "outcome"),
)
TENANT_DELIVERY_SECONDS = Histogram(
    "relaygrid_worker_tenant_delivery_seconds",
    "HTTP delivery latency by tenant", ("tenant",),
    buckets=(.01, .05, .1, .25, .5, 1, 2, 5, 10, 20, 60),
)
TENANT_ENDPOINT_DELIVERIES = Counter(
    "relaygrid_worker_tenant_endpoint_deliveries_total",
    "Delivery outcomes by tenant and endpoint",
    ("tenant", "endpoint", "outcome"),
)


class WorkerPrometheusMetrics:
    """Adapters for scheduler and executor metric protocols."""

    def observe_schedule(
        self, *, outcome: str, eligible_tenants: int, candidates_scanned: int,
        duration_seconds: float,
    ) -> None:
        SCHEDULER_WAIT.observe(max(0, duration_seconds))
        outcome_label = outcome if outcome in {"claimed", "empty", "claim_failed"} else "other"
        CLAIMS.labels(outcome_label).inc()

    def observe_execution(
        self, *, category: str, http_status: int | None, duration_seconds: float,
        response_truncated: bool,
    ) -> None:
        EXECUTIONS.labels(_bounded(category)).inc()
        EXECUTION_SECONDS.observe(max(0, duration_seconds))

    def observe_lease_renewal(self, *, succeeded: bool) -> None:
        LEASE_RENEWALS.labels("success" if succeeded else "failure").inc()


def _bounded(value: str) -> str:
    allowed = {
        "success", "http_redirect", "http_4xx", "http_429", "http_5xx",
        "http_other_failure", "endpoint_policy_failure", "signing_configuration_failure",
        "serialization_failure", "connect_timeout", "read_timeout", "write_timeout",
        "pool_timeout", "overall_timeout", "tls_failure", "connection_failure",
        "network_failure", "claim_lost", "lease_renewal_failure",
        "attempt_persistence_failure", "worker_stopping", "execution_failure",
    }
    return value if value in allowed else "other"
