"""Synchronous graceful-shutdown hooks for a delivery worker's claims."""
from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from uuid import UUID

from app.delivery.leases.exceptions import ClaimLost, WorkerStopping
from app.delivery.leases.manager import DeliveryClaim, LeaseManager


@dataclass(frozen=True, slots=True)
class ShutdownReport:
    released_unstarted: tuple[UUID, ...]
    unfinished_started: tuple[UUID, ...]


class WorkerLifecycle:
    """Stop new claims, release never-started work, and wait for active work."""

    def __init__(
        self,
        lease_manager: LeaseManager,
        *,
        claim_provider: Callable[..., DeliveryClaim | None] | None = None,
    ) -> None:
        self._lease_manager = lease_manager
        self._claim_provider = claim_provider or lease_manager.claim_next
        self._condition = threading.Condition()
        self._accepting = True
        self._claims: dict[UUID, tuple[DeliveryClaim, bool]] = {}

    @property
    def accepting_claims(self) -> bool:
        with self._condition:
            return self._accepting

    def claim_next(self, *, worker_id: str) -> DeliveryClaim | None:
        # Keep the lifecycle lock until a claim is either registered or rejected
        # by shutdown, so shutdown cannot miss a claim in flight.
        with self._condition:
            if not self._accepting:
                return None
            claim = self._claim_provider(worker_id=worker_id)
            if claim is not None:
                self._claims[claim.delivery_id] = (claim, False)
            return claim

    def mark_started(self, claim: DeliveryClaim) -> None:
        with self._condition:
            if not self._accepting:
                raise WorkerStopping("worker is stopping; do not start new delivery work")
            tracked = self._claims.get(claim.delivery_id)
            if tracked is None or tracked[0].owner_key != claim.owner_key:
                raise ClaimLost(f"claim for delivery {claim.delivery_id} is not active here")
            self._claims[claim.delivery_id] = (tracked[0], True)

    def finished(self, claim: DeliveryClaim) -> None:
        """Remove an in-flight claim after its result is durably recorded."""
        with self._condition:
            tracked = self._claims.get(claim.delivery_id)
            if tracked is None or tracked[0].owner_key != claim.owner_key:
                raise ClaimLost(f"claim for delivery {claim.delivery_id} is not active here")
            del self._claims[claim.delivery_id]
            self._condition.notify_all()

    def detach_unfinished(self, claim: DeliveryClaim) -> None:
        """Free local capacity while leaving the durable lease to expire.

        Use only when result persistence failed. The delivery remains protected
        by its database lease and can be recovered after expiry.
        """
        with self._condition:
            tracked = self._claims.get(claim.delivery_id)
            if tracked is None or tracked[0].owner_key != claim.owner_key:
                raise ClaimLost(f"claim for delivery {claim.delivery_id} is not active here")
            del self._claims[claim.delivery_id]
            self._condition.notify_all()

    def shutdown(
        self,
        *,
        grace_period_seconds: float,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> ShutdownReport:
        if grace_period_seconds < 0:
            raise ValueError("grace_period_seconds cannot be negative")
        deadline = monotonic() + grace_period_seconds
        with self._condition:
            self._accepting = False
            released: list[UUID] = []
            # Claims not marked started are safe to return immediately. Started
            # work remains leased while we give it the configured grace period.
            unstarted = [claim for claim, started in self._claims.values() if not started]
            for claim in unstarted:
                try:
                    self._lease_manager.release_unstarted(claim)
                    released.append(claim.delivery_id)
                except ClaimLost:
                    pass
                self._claims.pop(claim.delivery_id, None)

            while any(started for _, started in self._claims.values()):
                remaining = deadline - monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(timeout=remaining)

            unfinished = tuple(
                delivery_id
                for delivery_id, (_, started) in self._claims.items()
                if started
            )
            return ShutdownReport(
                released_unstarted=tuple(released),
                unfinished_started=unfinished,
            )
