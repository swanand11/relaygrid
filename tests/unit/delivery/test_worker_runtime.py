"""Configuration and lifecycle boundaries for the delivery worker."""
from __future__ import annotations

import base64
from datetime import UTC, datetime
from uuid import uuid4

import pytest

from app.delivery.leases.exceptions import ClaimLost
from app.delivery.leases.lifecycle import WorkerLifecycle
from app.delivery.worker.config import WorkerConfig


def _config(**overrides) -> WorkerConfig:
    values = {
        "database_url": "postgresql+psycopg://worker:secret@postgres/relaygrid",
        "signing_key_b64": base64.b64encode(b"k" * 32).decode(),
    }
    values.update(overrides)
    return WorkerConfig(**values)


def test_worker_config_accepts_valid_defaults() -> None:
    _config().validate()


@pytest.mark.parametrize(
    "overrides",
    [
        {"signing_key_b64": ""},
        {"signing_key_b64": "not-base64"},
        {"signing_key_b64": base64.b64encode(b"short").decode()},
        {"lease_renew_interval_seconds": 30},
        {"shutdown_grace_seconds": 1},
        {"poll_min_seconds": 2, "poll_max_seconds": 1},
    ],
)
def test_worker_config_rejects_invalid_settings(overrides: dict) -> None:
    with pytest.raises(ValueError):
        _config(**overrides).validate()


def test_lifecycle_uses_scheduler_claim_provider_and_can_detach() -> None:
    from app.delivery.leases.manager import DeliveryClaim

    delivery_id = uuid4()
    claim = DeliveryClaim(
        delivery_id=delivery_id,
        tenant_id=uuid4(),
        partition_key="partition",
        endpoint_id=uuid4(),
        worker_id="host:process",
        claim_token=uuid4(),
        lease_until=datetime.now(UTC),
    )
    observed: list[str] = []

    class LeaseStub:
        def claim_next(self, *, worker_id: str):
            raise AssertionError("scheduler claim provider should be used")

    def scheduler_claim(*, worker_id: str):
        observed.append(worker_id)
        return claim

    lifecycle = WorkerLifecycle(LeaseStub(), claim_provider=scheduler_claim)  # type: ignore[arg-type]
    assert lifecycle.claim_next(worker_id="host:process") == claim
    lifecycle.mark_started(claim)
    lifecycle.detach_unfinished(claim)
    assert observed == ["host:process"]
    with pytest.raises(ClaimLost):
        lifecycle.finished(claim)
