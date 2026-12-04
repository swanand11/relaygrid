"""Async orchestration for bounded delivery work and lease recovery."""
from __future__ import annotations

import asyncio
import logging
import socket
from collections.abc import Callable
from time import perf_counter
from uuid import uuid4

from app.delivery.executor import HttpDeliveryExecutor
from app.delivery.failures import DecisionKind, FailureManager
from app.delivery.leases import DeliveryClaim, LeaseManager, WorkerLifecycle
from app.delivery.leases.exceptions import ClaimLost
from app.delivery.scheduling import TenantFairScheduler
from app.delivery.worker.config import WorkerConfig
from app.delivery.worker.kafka_handoff import KafkaDeliveryHandoff
from app.delivery.worker.metrics import (
    ACTIVE_WORKER,
    AVAILABLE_SLOTS,
    CLAIMS,
    DB_ERRORS,
    IN_FLIGHT,
    RECOVERIES,
    RECOVERY_SECONDS,
    SHUTDOWN_SECONDS,
    STARTUP_SECONDS,
    WORKER_READY,
)

logger = logging.getLogger(__name__)


class WorkerRuntime:
    def __init__(
        self,
        config: WorkerConfig,
        lease_manager: LeaseManager,
        scheduler: TenantFairScheduler,
        failures: FailureManager,
        executor: HttpDeliveryExecutor,
        *,
        lifecycle: WorkerLifecycle | None = None,
        kafka_handoff: KafkaDeliveryHandoff | None = None,
        ping_database: Callable[[], None],
    ) -> None:
        self.config = config
        self.leases = lease_manager
        self.scheduler = scheduler
        self.failures = failures
        self.executor = executor
        self.lifecycle = lifecycle or WorkerLifecycle(
            lease_manager,
            claim_provider=lambda *, worker_id: scheduler.claim_next(worker_id=worker_id),
        )
        self.ping_database = ping_database
        self.kafka_handoff = kafka_handoff
        self.worker_id = f"{socket.gethostname()}:{uuid4().hex}"
        self.initialized = False
        self.shutting_down = False
        self.last_db_success = 0.0
        self._stop = asyncio.Event()
        self._active: set[asyncio.Task] = set()
        self._background: set[asyncio.Task] = set()
        self._ready_lock = asyncio.Lock()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._work_ready = asyncio.Event()

    async def start(self) -> None:
        started = perf_counter()
        self._loop = asyncio.get_running_loop()
        await self._ping()
        self.initialized = True
        self.last_db_success = perf_counter()
        ACTIVE_WORKER.set(1)
        WORKER_READY.set(1)
        self._background = {
            asyncio.create_task(self._dispatch_loop(), name="delivery-dispatch"),
            asyncio.create_task(self._recovery_loop(), name="lease-recovery"),
        }
        if self.kafka_handoff is not None:
            self.kafka_handoff.start()
        for task in self._background:
            task.add_done_callback(self._background_done)
        await asyncio.sleep(0)
        if any(task.done() and task.exception() for task in self._background):
            self.initialized = False
            WORKER_READY.set(0)
            raise RuntimeError("worker background task failed during startup")
        STARTUP_SECONDS.observe(perf_counter() - started)
        logger.info("worker started", extra={"worker_id": self.worker_id})

    async def stop(self) -> None:
        if self.shutting_down:
            return
        started = perf_counter()
        self.shutting_down = True
        self.initialized = False
        ACTIVE_WORKER.set(0)
        WORKER_READY.set(0)
        self._stop.set()
        self._loop = None
        if self.kafka_handoff is not None:
            self.kafka_handoff.stop()
            await asyncio.to_thread(self.kafka_handoff.join, 5)
        for task in self._background:
            task.cancel()
        await asyncio.gather(*self._background, return_exceptions=True)
        # Allow C2's synchronous shutdown to wait without blocking HTTP health.
        try:
            report = await asyncio.to_thread(
                self.lifecycle.shutdown,
                grace_period_seconds=self.config.shutdown_grace_seconds,
            )
            del report
        except Exception:
            logger.exception("worker lifecycle shutdown failed")
        pending = [task for task in self._active if not task.done()]
        for task in pending:
            task.cancel()
        await asyncio.gather(*pending, return_exceptions=True)
        await self.executor.aclose()
        SHUTDOWN_SECONDS.observe(perf_counter() - started)
        logger.info("worker stopped", extra={"worker_id": self.worker_id})

    @property
    def ready(self) -> bool:
        return (
            self.initialized and not self.shutting_down
            and perf_counter() - self.last_db_success < max(15.0, self.config.recovery_interval_seconds * 3)
        )

    async def _ping(self) -> None:
        try:
            await asyncio.to_thread(self.ping_database)
            self.last_db_success = perf_counter()
        except Exception:
            DB_ERRORS.labels("readiness").inc()
            raise

    async def _dispatch_loop(self) -> None:
        delay = self.config.poll_min_seconds
        while not self._stop.is_set():
            if len(self._active) >= self.config.max_in_flight:
                AVAILABLE_SLOTS.set(0)
                await self._sleep_or_stop(.02)
                continue
            try:
                CLAIMS.labels("requested").inc()
                claim = await asyncio.to_thread(self.lifecycle.claim_next, worker_id=self.worker_id)
                AVAILABLE_SLOTS.set(max(0, self.config.max_in_flight - len(self._active)))
                if claim is None:
                    delay = min(self.config.poll_max_seconds, max(self.config.poll_min_seconds, delay * 1.5))
                    await self._sleep_or_stop(delay)
                    continue
                delay = self.config.poll_min_seconds
                task = asyncio.create_task(self._process(claim), name=f"delivery-{claim.delivery_id}")
                self._active.add(task)
                IN_FLIGHT.set(len(self._active))
                task.add_done_callback(self._task_done)
            except Exception:
                DB_ERRORS.labels("claim").inc()
                logger.exception("worker claim cycle failed", extra={"worker_id": self.worker_id})
                await self._sleep_or_stop(delay)

    def _task_done(self, task: asyncio.Task) -> None:
        self._active.discard(task)
        IN_FLIGHT.set(len(self._active))
        AVAILABLE_SLOTS.set(max(0, self.config.max_in_flight - len(self._active)))
        error = task.exception() if not task.cancelled() else None
        if error is not None:
            logger.error(
                "delivery task ended unexpectedly",
                extra={"worker_id": self.worker_id, "error_type": type(error).__name__},
                exc_info=(type(error), error, error.__traceback__),
            )

    def _background_done(self, task: asyncio.Task) -> None:
        if task.cancelled() or self._stop.is_set():
            return
        error = task.exception()
        self.initialized = False
        WORKER_READY.set(0)
        if error is not None:
            logger.error(
                "critical worker background task terminated",
                extra={"worker_id": self.worker_id, "task": task.get_name(), "error_type": type(error).__name__},
                exc_info=(type(error), error, error.__traceback__),
            )
        else:
            logger.error(
                "critical worker background task exited",
                extra={"worker_id": self.worker_id, "task": task.get_name()},
            )

    async def _process(self, claim: DeliveryClaim) -> None:
        try:
            decision = await asyncio.to_thread(self.failures.authorize_attempt, claim)
            if decision.kind != DecisionKind.PERMITTED:
                await asyncio.to_thread(self.lifecycle.finished, claim)
                return
            outcome = await self.executor.execute(claim, lifecycle=self.lifecycle)
            try:
                await asyncio.to_thread(self.failures.apply_outcome, outcome)
            except ClaimLost:
                await asyncio.to_thread(self.lifecycle.detach_unfinished, claim)
                CLAIMS.labels("claim_lost").inc()
                return
            except Exception:
                DB_ERRORS.labels("persist_outcome").inc()
                logger.exception(
                    "delivery outcome persistence failed; lease left for recovery",
                    extra={"worker_id": self.worker_id, "delivery_id": str(claim.delivery_id)},
                )
                await asyncio.to_thread(self.lifecycle.detach_unfinished, claim)
                return
            await asyncio.to_thread(self.lifecycle.finished, claim)
        except asyncio.CancelledError:
            # C4 cancels partner I/O; keep the lease until C2 recovery after expiry.
            try:
                await asyncio.to_thread(self.lifecycle.detach_unfinished, claim)
            except ClaimLost:
                pass
            raise
        except ClaimLost:
            CLAIMS.labels("claim_lost").inc()
            try:
                await asyncio.to_thread(self.lifecycle.finished, claim)
            except ClaimLost:
                pass
        except Exception:
            DB_ERRORS.labels("process_delivery").inc()
            logger.exception(
                "delivery processing failed",
                extra={"worker_id": self.worker_id, "delivery_id": str(claim.delivery_id)},
            )
            try:
                await asyncio.to_thread(self.lifecycle.detach_unfinished, claim)
            except ClaimLost:
                pass

    async def _recovery_loop(self) -> None:
        while not self._stop.is_set():
            started = perf_counter()
            try:
                recovered = await asyncio.to_thread(
                    self.leases.recover_expired,
                    limit=self.config.recovery_batch_size,
                )
                RECOVERIES.inc(len(recovered))
                self.last_db_success = perf_counter()
                await self._ping()
            except asyncio.CancelledError:
                raise
            except Exception:
                DB_ERRORS.labels("recovery").inc()
                logger.exception("expired lease recovery failed", extra={"worker_id": self.worker_id})
            finally:
                RECOVERY_SECONDS.observe(perf_counter() - started)
            await self._sleep_or_stop(self.config.recovery_interval_seconds)

    async def _sleep_or_stop(self, delay: float) -> None:
        try:
            await asyncio.wait_for(self._work_ready.wait(), timeout=delay)
            self._work_ready.clear()
        except TimeoutError:
            return

    def notify_durable_work(self, _event_id, delivery_ids) -> None:
        """Wake scheduler polling after a Kafka envelope was confirmed in PostgreSQL."""
        loop = self._loop
        if loop is not None and delivery_ids and not self.shutting_down:
            loop.call_soon_threadsafe(self._work_ready.set)
