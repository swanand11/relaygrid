"""Async HTTP delivery execution with HMAC signing and lease fencing."""
from __future__ import annotations

import asyncio
import logging
import re
import ssl
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from time import perf_counter
from typing import Protocol, Self
from uuid import UUID

import httpcore
import httpx
from sqlalchemy import func, or_, select, update
from sqlalchemy.orm import Session

from app.delivery.executor.exceptions import (
    EndpointPolicyError,
    ExecutorConfigurationError,
    RequestSerializationError,
    SigningConfigurationError,
)
from app.delivery.executor.signing import (
    SecretDecryptor,
    canonical_signing_input,
    serialize_delivery_envelope,
    sign_request,
    signature_header_value,
)
from app.delivery.executor.transport import (
    EndpointUrlPolicy,
    PinnedAddressRegistry,
    PinnedHttpsTransport,
    _TlsHandshakeFailure,
)
from app.delivery.leases import DeliveryClaim, LeaseManager
from app.delivery.leases.exceptions import ClaimLost, WorkerStopping
from app.delivery.leases.lifecycle import WorkerLifecycle
from app.models import DeliveryAttempt, Endpoint, EndpointSigningKey, Event

logger = logging.getLogger(__name__)
_BEARER_TOKEN = re.compile(r"(?i)(bearer\s+)[A-Za-z0-9._~+/-]+=*")
_SENSITIVE_FIELD = re.compile(
    r'(?i)((?:password|secret|token|authorization|signature)\s*["\']?\s*[:=]\s*["\']?)[^,\s"\'}]+'
)


class OutcomeCategory(StrEnum):
    SUCCESS = "success"
    HTTP_REDIRECT = "http_redirect"
    HTTP_4XX = "http_4xx"
    HTTP_429 = "http_429"
    HTTP_5XX = "http_5xx"
    HTTP_OTHER_FAILURE = "http_other_failure"
    ENDPOINT_POLICY_FAILURE = "endpoint_policy_failure"
    SIGNING_CONFIGURATION_FAILURE = "signing_configuration_failure"
    SERIALIZATION_FAILURE = "serialization_failure"
    CONNECT_TIMEOUT = "connect_timeout"
    READ_TIMEOUT = "read_timeout"
    WRITE_TIMEOUT = "write_timeout"
    POOL_TIMEOUT = "pool_timeout"
    OVERALL_TIMEOUT = "overall_timeout"
    TLS_FAILURE = "tls_failure"
    CONNECTION_FAILURE = "connection_failure"
    NETWORK_FAILURE = "network_failure"
    CLAIM_LOST = "claim_lost"
    LEASE_RENEWAL_FAILURE = "lease_renewal_failure"
    ATTEMPT_PERSISTENCE_FAILURE = "attempt_persistence_failure"
    WORKER_STOPPING = "worker_stopping"
    EXECUTION_FAILURE = "execution_failure"


@dataclass(frozen=True, slots=True)
class ExecutionOutcome:
    claim: DeliveryClaim
    attempt_number: int | None
    started_at: datetime
    finished_at: datetime
    duration_ms: int
    category: OutcomeCategory
    http_status: int | None = None
    retry_after: str | None = None
    response_excerpt: str | None = None
    response_truncated: bool = False
    error_message: str | None = None

    @property
    def succeeded(self) -> bool:
        return self.category == OutcomeCategory.SUCCESS


class ExecutorMetrics(Protocol):
    """Optional low-cardinality execution metrics sink."""

    def observe_execution(
        self,
        *,
        category: str,
        http_status: int | None,
        duration_seconds: float,
        response_truncated: bool,
    ) -> None: ...

    def observe_lease_renewal(self, *, succeeded: bool) -> None: ...


@dataclass(frozen=True, slots=True)
class _SigningKey:
    key_id: str
    secret: bytes


@dataclass(frozen=True, slots=True)
class _ExecutionContext:
    endpoint_id: UUID
    tenant_id: UUID
    endpoint_url: str
    event_id: UUID
    event_type: str
    payload: dict
    partition_key: str
    sequence_no: int
    occurred_at: datetime
    signing_keys: tuple[_SigningKey, ...]


@dataclass(frozen=True, slots=True)
class _AttemptStart:
    attempt_id: UUID
    attempt_number: int
    started_at: datetime


@dataclass(frozen=True, slots=True)
class _HttpResult:
    category: OutcomeCategory
    http_status: int | None
    retry_after: str | None
    excerpt: str | None
    truncated: bool
    error_message: str | None
    duration_ms: int


class HttpDeliveryExecutor:
    """Execute a previously claimed delivery and return a Component 5 outcome.

    The executor persists attempt start and finish records but never transitions
    the delivery status. Component 5 owns success, retry, and terminal-state
    decisions after receiving the returned outcome.
    """

    def __init__(
        self,
        session_factory: Callable[[], Session],
        lease_manager: LeaseManager,
        secret_decryptor: SecretDecryptor,
        *,
        url_policy: EndpointUrlPolicy | None = None,
        client: httpx.AsyncClient | None = None,
        connect_timeout_seconds: float = 5.0,
        read_timeout_seconds: float = 10.0,
        write_timeout_seconds: float = 10.0,
        pool_timeout_seconds: float = 5.0,
        total_timeout_seconds: float = 20.0,
        lease_renew_interval_seconds: float = 8.0,
        max_response_excerpt_bytes: int = 4096,
        metrics: ExecutorMetrics | None = None,
        ca_file: str | None = None,
    ) -> None:
        timeout_values = (
            connect_timeout_seconds,
            read_timeout_seconds,
            write_timeout_seconds,
            pool_timeout_seconds,
            total_timeout_seconds,
            lease_renew_interval_seconds,
        )
        if any(value <= 0 for value in timeout_values):
            raise ExecutorConfigurationError("timeouts must be positive")
        if lease_renew_interval_seconds >= lease_manager.lease_seconds:
            raise ExecutorConfigurationError("lease renewal interval must be shorter than lease")
        if max_response_excerpt_bytes < 1:
            raise ExecutorConfigurationError("max_response_excerpt_bytes must be positive")

        self._session_factory = session_factory
        self._lease_manager = lease_manager
        self._secret_decryptor = secret_decryptor
        self._url_policy = url_policy or EndpointUrlPolicy(PinnedAddressRegistry())
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            transport=PinnedHttpsTransport(self._url_policy.registry, ca_file=ca_file),
            timeout=httpx.Timeout(
                connect=connect_timeout_seconds,
                read=read_timeout_seconds,
                write=write_timeout_seconds,
                pool=pool_timeout_seconds,
            ),
            follow_redirects=False,
            trust_env=False,
        )
        self.connect_timeout_seconds = connect_timeout_seconds
        self.read_timeout_seconds = read_timeout_seconds
        self.write_timeout_seconds = write_timeout_seconds
        self.pool_timeout_seconds = pool_timeout_seconds
        self.total_timeout_seconds = total_timeout_seconds
        self.lease_renew_interval_seconds = lease_renew_interval_seconds
        self.max_response_excerpt_bytes = max_response_excerpt_bytes
        self._metrics = metrics

    async def aclose(self) -> None:
        """Close the reusable HTTP pool when this executor owns it."""
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, exc_type, exc, traceback) -> None:
        await self.aclose()

    async def execute(
        self,
        claim: DeliveryClaim,
        *,
        lifecycle: WorkerLifecycle | None = None,
    ) -> ExecutionOutcome:
        """Execute one claimed delivery; never acquire or release the claim."""
        started_clock = perf_counter()
        app_started_at = datetime.now(UTC)
        try:
            context = await asyncio.to_thread(self._load_context, claim)
        except ClaimLost:
            return await self._outcome(
                claim,
                None,
                app_started_at,
                OutcomeCategory.CLAIM_LOST,
                duration_ms=self._elapsed_ms(started_clock),
            )
        except SigningConfigurationError:
            return await self._record_preflight_failure(
                claim,
                app_started_at,
                started_clock,
                OutcomeCategory.SIGNING_CONFIGURATION_FAILURE,
            )
        except Exception as exc:
            logger.error(
                "delivery execution context could not be loaded (%s)",
                type(exc).__name__,
                extra={"delivery_id": str(claim.delivery_id), "tenant_id": str(claim.tenant_id)},
            )
            return await self._outcome(
                claim,
                None,
                app_started_at,
                OutcomeCategory.EXECUTION_FAILURE,
                duration_ms=self._elapsed_ms(started_clock),
            )

        try:
            resolved = await self._url_policy.validate_and_pin(context.endpoint_url)
            request, secrets = self._build_request(context, claim, resolved.url)
        except EndpointPolicyError:
            return await self._record_preflight_failure(
                claim,
                app_started_at,
                started_clock,
                OutcomeCategory.ENDPOINT_POLICY_FAILURE,
            )
        except SigningConfigurationError:
            return await self._record_preflight_failure(
                claim,
                app_started_at,
                started_clock,
                OutcomeCategory.SIGNING_CONFIGURATION_FAILURE,
            )
        except RequestSerializationError:
            return await self._record_preflight_failure(
                claim,
                app_started_at,
                started_clock,
                OutcomeCategory.SERIALIZATION_FAILURE,
            )
        except Exception as exc:
            logger.error(
                "delivery request could not be prepared (%s)",
                type(exc).__name__,
                extra={
                    "delivery_id": str(claim.delivery_id),
                    "endpoint_id": str(claim.endpoint_id),
                    "error_type": type(exc).__name__,
                },
            )
            return await self._record_preflight_failure(
                claim,
                app_started_at,
                started_clock,
                OutcomeCategory.EXECUTION_FAILURE,
            )

        if lifecycle is not None:
            try:
                lifecycle.mark_started(claim)
            except WorkerStopping:
                return await self._outcome(
                    claim,
                    None,
                    app_started_at,
                    OutcomeCategory.WORKER_STOPPING,
                    duration_ms=self._elapsed_ms(started_clock),
                )
            except ClaimLost:
                return await self._outcome(
                    claim,
                    None,
                    app_started_at,
                    OutcomeCategory.CLAIM_LOST,
                    duration_ms=self._elapsed_ms(started_clock),
                )

        try:
            attempt = await asyncio.to_thread(self._persist_attempt_start, claim)
        except ClaimLost:
            return await self._outcome(
                claim,
                None,
                app_started_at,
                OutcomeCategory.CLAIM_LOST,
                duration_ms=self._elapsed_ms(started_clock),
            )
        except Exception:
            logger.error(
                "delivery attempt start could not be persisted",
                extra={"delivery_id": str(claim.delivery_id)},
            )
            return await self._outcome(
                claim,
                None,
                app_started_at,
                OutcomeCategory.ATTEMPT_PERSISTENCE_FAILURE,
                duration_ms=self._elapsed_ms(started_clock),
            )

        http_started = perf_counter()
        result = await self._send_with_heartbeat(claim, request, secrets, http_started)
        try:
            finished_at = await asyncio.to_thread(
                self._persist_attempt_finish,
                claim,
                attempt,
                result,
            )
        except ClaimLost:
            result = _HttpResult(
                category=OutcomeCategory.CLAIM_LOST,
                http_status=result.http_status,
                retry_after=result.retry_after,
                excerpt=None,
                truncated=result.truncated,
                error_message=OutcomeCategory.CLAIM_LOST.value,
                duration_ms=result.duration_ms,
            )
            finished_at = datetime.now(UTC)
        except Exception:
            logger.error(
                "delivery attempt result could not be persisted",
                extra={"delivery_id": str(claim.delivery_id), "attempt_number": attempt.attempt_number},
            )
            result = _HttpResult(
                category=OutcomeCategory.ATTEMPT_PERSISTENCE_FAILURE,
                http_status=result.http_status,
                retry_after=result.retry_after,
                excerpt=None,
                truncated=result.truncated,
                error_message=OutcomeCategory.ATTEMPT_PERSISTENCE_FAILURE.value,
                duration_ms=result.duration_ms,
            )
            finished_at = datetime.now(UTC)

        outcome = ExecutionOutcome(
            claim=claim,
            attempt_number=attempt.attempt_number,
            started_at=attempt.started_at,
            finished_at=finished_at,
            duration_ms=result.duration_ms,
            category=result.category,
            http_status=result.http_status,
            retry_after=result.retry_after,
            response_excerpt=result.excerpt,
            response_truncated=result.truncated,
            error_message=result.error_message,
        )
        self._log_outcome(outcome)
        self._emit_metrics(outcome)
        return outcome

    def _load_context(self, claim: DeliveryClaim) -> _ExecutionContext:
        with self._session_factory() as session, session.begin():
            delivery = self._lease_manager.require_owned(session, claim)
            if (
                delivery.tenant_id != claim.tenant_id
                or delivery.endpoint_id != claim.endpoint_id
                or delivery.partition_key != claim.partition_key
            ):
                raise ClaimLost("claim identity no longer matches delivery")
            event = session.get(Event, delivery.event_id)
            endpoint = session.get(Endpoint, delivery.endpoint_id)
            if event is None or endpoint is None:
                raise SigningConfigurationError("delivery context is incomplete")
            if event.tenant_id != delivery.tenant_id or endpoint.tenant_id != delivery.tenant_id:
                raise SigningConfigurationError("delivery context crosses tenant ownership")
            db_now = session.scalar(select(func.clock_timestamp()))
            if db_now is None:
                raise RuntimeError("database clock returned no timestamp")
            key_rows = session.scalars(
                select(EndpointSigningKey)
                .where(
                    EndpointSigningKey.endpoint_id == endpoint.id,
                    EndpointSigningKey.is_active.is_(True),
                    EndpointSigningKey.valid_from <= db_now,
                    or_(
                        EndpointSigningKey.valid_until.is_(None),
                        EndpointSigningKey.valid_until > db_now,
                    ),
                )
                .order_by(EndpointSigningKey.key_id)
            ).all()
            if not key_rows:
                raise SigningConfigurationError("endpoint has no currently valid signing key")
            if len(key_rows) > 2:
                raise SigningConfigurationError("endpoint has more than two valid signing keys")
            signing_keys = tuple(
                _SigningKey(
                    key_id=row.key_id,
                    secret=self._secret_decryptor.decrypt(
                        bytes(row.encrypted_secret), endpoint_id=endpoint.id, key_id=row.key_id
                    ),
                )
                for row in key_rows
            )
            return _ExecutionContext(
                endpoint_id=endpoint.id,
                tenant_id=delivery.tenant_id,
                endpoint_url=endpoint.url,
                event_id=event.id,
                event_type=event.event_type,
                payload=event.payload,
                partition_key=delivery.partition_key,
                sequence_no=delivery.sequence_no,
                occurred_at=event.occurred_at,
                signing_keys=signing_keys,
            )

    def _build_request(
        self, context: _ExecutionContext, claim: DeliveryClaim, endpoint_url: str
    ) -> tuple[httpx.Request, tuple[bytes, ...]]:
        envelope = {
            "delivery_id": str(claim.delivery_id),
            "event_id": str(context.event_id),
            "event_type": context.event_type,
            "occurred_at": context.occurred_at.astimezone(UTC).isoformat().replace("+00:00", "Z"),
            "partition_key": context.partition_key,
            "sequence_no": context.sequence_no,
            "tenant_id": str(context.tenant_id),
            "payload": context.payload,
        }
        body = serialize_delivery_envelope(envelope)
        timestamp = datetime.now(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")
        headers = [
            ("Content-Type", "application/json"),
            ("X-RelayGrid-Event-Id", str(context.event_id)),
            ("X-RelayGrid-Delivery-Id", str(claim.delivery_id)),
            ("X-RelayGrid-Event-Type", context.event_type),
            ("X-RelayGrid-Timestamp", timestamp),
        ]
        request = self._client.build_request("POST", endpoint_url, headers=headers, content=body)
        signing_input = canonical_signing_input(
            timestamp=timestamp,
            method=request.method,
            path_and_query=request.url.raw_path,
            body=body,
        )
        for signing_key in context.signing_keys:
            signature = sign_request(signing_key.secret, signing_input)
            headers.append(
                (
                    "X-RelayGrid-Signature",
                    signature_header_value(signing_key.key_id, signature),
                )
            )
        request = self._client.build_request("POST", endpoint_url, headers=headers, content=body)
        return request, tuple(key.secret for key in context.signing_keys)

    def _persist_attempt_start(self, claim: DeliveryClaim) -> _AttemptStart:
        with self._session_factory() as session, session.begin():
            delivery = self._lease_manager.require_owned(session, claim)
            attempt_number = delivery.attempt_count + 1
            started_at = session.scalar(select(func.clock_timestamp()))
            if started_at is None:
                raise RuntimeError("database clock returned no timestamp")
            delivery.attempt_count = attempt_number
            delivery.updated_at = started_at
            attempt = DeliveryAttempt(
                delivery_id=delivery.id,
                attempt_number=attempt_number,
                started_at=started_at,
            )
            session.add(attempt)
            session.flush()
            return _AttemptStart(attempt.id, attempt_number, started_at)

    async def _record_preflight_failure(
        self,
        claim: DeliveryClaim,
        started_at: datetime,
        started_clock: float,
        category: OutcomeCategory,
    ) -> ExecutionOutcome:
        try:
            attempt, finished_at = await asyncio.to_thread(
                self._persist_preflight_failure, claim, category
            )
        except ClaimLost:
            outcome = await self._outcome(
                claim,
                None,
                started_at,
                OutcomeCategory.CLAIM_LOST,
                duration_ms=self._elapsed_ms(started_clock),
            )
            self._emit_metrics(outcome)
            return outcome
        except Exception:
            logger.error(
                "preflight failure could not be persisted",
                extra={"delivery_id": str(claim.delivery_id), "failure_category": category.value},
            )
            outcome = await self._outcome(
                claim,
                None,
                started_at,
                OutcomeCategory.ATTEMPT_PERSISTENCE_FAILURE,
                duration_ms=self._elapsed_ms(started_clock),
            )
            self._emit_metrics(outcome)
            return outcome

        outcome = ExecutionOutcome(
            claim=claim,
            attempt_number=attempt.attempt_number,
            started_at=attempt.started_at,
            finished_at=finished_at,
            duration_ms=self._elapsed_ms(started_clock),
            category=category,
            error_message=category.value,
        )
        self._log_outcome(outcome)
        self._emit_metrics(outcome)
        return outcome

    def _persist_preflight_failure(
        self, claim: DeliveryClaim, category: OutcomeCategory
    ) -> tuple[_AttemptStart, datetime]:
        with self._session_factory() as session, session.begin():
            delivery = self._lease_manager.require_owned(session, claim)
            now = session.scalar(select(func.clock_timestamp()))
            if now is None:
                raise RuntimeError("database clock returned no timestamp")
            attempt_number = delivery.attempt_count + 1
            delivery.attempt_count = attempt_number
            delivery.updated_at = now
            attempt = DeliveryAttempt(
                delivery_id=delivery.id,
                attempt_number=attempt_number,
                started_at=now,
                finished_at=now,
                duration_ms=0,
                error_message=category.value,
            )
            session.add(attempt)
            session.flush()
            return _AttemptStart(attempt.id, attempt_number, now), now

    async def _send_with_heartbeat(
        self,
        claim: DeliveryClaim,
        request: httpx.Request,
        secrets: tuple[bytes, ...],
        started: float,
    ) -> _HttpResult:
        loop = asyncio.get_running_loop()
        lease_failure: asyncio.Future[OutcomeCategory] = loop.create_future()
        stop_heartbeat = asyncio.Event()
        heartbeat_task = asyncio.create_task(
            self._heartbeat(claim, stop_heartbeat, lease_failure)
        )
        request_task = asyncio.create_task(
            self._perform_request(request, secrets, started)
        )
        try:
            done, _ = await asyncio.wait(
                (request_task, lease_failure),
                timeout=self.total_timeout_seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if not done:
                request_task.cancel()
                await asyncio.gather(request_task, return_exceptions=True)
                return _HttpResult(
                    OutcomeCategory.OVERALL_TIMEOUT,
                    None,
                    None,
                    None,
                    False,
                    OutcomeCategory.OVERALL_TIMEOUT.value,
                    self._elapsed_ms(started),
                )
            if lease_failure in done:
                category = lease_failure.result()
                request_task.cancel()
                await asyncio.gather(request_task, return_exceptions=True)
                return _HttpResult(
                    category,
                    None,
                    None,
                    None,
                    False,
                    category.value,
                    self._elapsed_ms(started),
                )
            return request_task.result()
        except asyncio.CancelledError:
            request_task.cancel()
            raise
        finally:
            stop_heartbeat.set()
            heartbeat_task.cancel()
            await asyncio.gather(heartbeat_task, return_exceptions=True)

    async def _heartbeat(
        self,
        claim: DeliveryClaim,
        stop: asyncio.Event,
        failure: asyncio.Future[OutcomeCategory],
    ) -> None:
        while not stop.is_set():
            try:
                await asyncio.wait_for(stop.wait(), self.lease_renew_interval_seconds)
                return
            except TimeoutError:
                pass
            try:
                await asyncio.to_thread(self._lease_manager.renew, claim)
            except ClaimLost:
                self._record_lease_renewal(False)
                if not failure.done():
                    failure.set_result(OutcomeCategory.CLAIM_LOST)
                return
            except Exception:
                self._record_lease_renewal(False)
                logger.error(
                    "delivery lease renewal failed",
                    extra={"delivery_id": str(claim.delivery_id)},
                )
                if not failure.done():
                    failure.set_result(OutcomeCategory.LEASE_RENEWAL_FAILURE)
                return
            else:
                self._record_lease_renewal(True)

    def _record_lease_renewal(self, succeeded: bool) -> None:
        callback = getattr(self._metrics, "observe_lease_renewal", None)
        if callback is not None:
            callback(succeeded=succeeded)

    async def _perform_request(
        self, request: httpx.Request, secrets: tuple[bytes, ...], started: float
    ) -> _HttpResult:
        response: httpx.Response | None = None
        try:
            response = await self._client.send(
                request,
                stream=True,
                follow_redirects=False,
            )
            excerpt, truncated = await self._read_excerpt(response)
            retry_after = response.headers.get("Retry-After")
            if retry_after is not None:
                retry_after = retry_after[:256]
            status = response.status_code
            if 200 <= status < 300:
                category = OutcomeCategory.SUCCESS
            elif status == 429:
                category = OutcomeCategory.HTTP_429
            elif 300 <= status < 400:
                category = OutcomeCategory.HTTP_REDIRECT
            elif 400 <= status < 500:
                category = OutcomeCategory.HTTP_4XX
            elif 500 <= status < 600:
                category = OutcomeCategory.HTTP_5XX
            else:
                category = OutcomeCategory.HTTP_OTHER_FAILURE
            safe_excerpt, redaction_truncated = self._redact_excerpt(excerpt, secrets)
            return _HttpResult(
                category,
                status,
                retry_after,
                safe_excerpt,
                truncated or redaction_truncated,
                None if category == OutcomeCategory.SUCCESS else category.value,
                self._elapsed_ms(started),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            category = self._classify_exception(exc)
            logger.error("HTTP request failed (%s)", type(exc).__name__)
            return _HttpResult(
                category,
                None,
                None,
                None,
                False,
                category.value,
                self._elapsed_ms(started),
            )
        finally:
            if response is not None:
                await response.aclose()

    async def _read_excerpt(self, response: httpx.Response) -> tuple[str | None, bool]:
        if response.is_stream_consumed:
            content = response.content
            excerpt = content[: self.max_response_excerpt_bytes]
            return (
                excerpt.decode("utf-8", errors="replace") if excerpt else None,
                len(content) > self.max_response_excerpt_bytes,
            )
        collected = bytearray()
        truncated = False
        async for chunk in response.aiter_raw():
            available = self.max_response_excerpt_bytes - len(collected)
            if len(chunk) > available:
                collected.extend(chunk[:available])
                truncated = True
                break
            collected.extend(chunk)
            if len(collected) == self.max_response_excerpt_bytes:
                # Read one more chunk only to distinguish exact-size from truncated.
                continue
        if not collected:
            return None, truncated
        return bytes(collected).decode("utf-8", errors="replace"), truncated

    def _redact_excerpt(
        self, excerpt: str | None, secrets: tuple[bytes, ...]
    ) -> tuple[str | None, bool]:
        if excerpt is None:
            return None, False
        redacted = _BEARER_TOKEN.sub(r"\1[REDACTED]", excerpt)
        redacted = _SENSITIVE_FIELD.sub(r"\1[REDACTED]", redacted)
        for secret in secrets:
            if secret:
                redacted = redacted.replace(secret.decode("utf-8", errors="ignore"), "[REDACTED]")
        encoded = redacted.encode("utf-8")
        if len(encoded) > self.max_response_excerpt_bytes:
            return encoded[: self.max_response_excerpt_bytes].decode("utf-8", errors="ignore"), True
        return redacted, False

    def _persist_attempt_finish(
        self,
        claim: DeliveryClaim,
        attempt: _AttemptStart,
        result: _HttpResult,
    ) -> datetime:
        with self._session_factory() as session, session.begin():
            delivery = self._lease_manager.require_owned(session, claim)
            finished_at = session.scalar(select(func.clock_timestamp()))
            if finished_at is None:
                raise RuntimeError("database clock returned no timestamp")
            completed = session.scalar(
                update(DeliveryAttempt)
                .where(
                    DeliveryAttempt.id == attempt.attempt_id,
                    DeliveryAttempt.delivery_id == delivery.id,
                    DeliveryAttempt.attempt_number == attempt.attempt_number,
                    DeliveryAttempt.finished_at.is_(None),
                )
                .values(
                    finished_at=finished_at,
                    http_status=result.http_status,
                    response_excerpt=result.excerpt,
                    error_message=result.error_message,
                    duration_ms=result.duration_ms,
                )
                .returning(DeliveryAttempt.id)
            )
            if completed is None:
                raise RuntimeError("delivery attempt was already completed or is missing")
            delivery.last_http_status = result.http_status
            delivery.last_error = result.error_message
            delivery.updated_at = finished_at
            return finished_at

    async def _outcome(
        self,
        claim: DeliveryClaim,
        attempt_number: int | None,
        started_at: datetime,
        category: OutcomeCategory,
        *,
        duration_ms: int,
    ) -> ExecutionOutcome:
        outcome = ExecutionOutcome(
            claim=claim,
            attempt_number=attempt_number,
            started_at=started_at,
            finished_at=datetime.now(UTC),
            duration_ms=duration_ms,
            category=category,
            error_message=category.value,
        )
        self._log_outcome(outcome)
        return outcome

    def _log_outcome(self, outcome: ExecutionOutcome) -> None:
        logger.info(
            "delivery HTTP execution completed",
            extra={
                "delivery_id": str(outcome.claim.delivery_id),
                "tenant_id": str(outcome.claim.tenant_id),
                "endpoint_id": str(outcome.claim.endpoint_id),
                "attempt_number": outcome.attempt_number,
                "category": outcome.category.value,
                "http_status": outcome.http_status,
                "duration_ms": outcome.duration_ms,
                "response_truncated": outcome.response_truncated,
            },
        )

    def _emit_metrics(self, outcome: ExecutionOutcome) -> None:
        if self._metrics is None:
            return
        try:
            self._metrics.observe_execution(
                category=outcome.category.value,
                http_status=outcome.http_status,
                duration_seconds=outcome.duration_ms / 1000,
                response_truncated=outcome.response_truncated,
            )
        except Exception:
            logger.error("delivery executor metrics sink failed")

    @staticmethod
    def _classify_exception(exc: Exception) -> OutcomeCategory:
        cause: BaseException | None = exc
        while cause is not None:
            if isinstance(cause, (_TlsHandshakeFailure, ssl.SSLError)):
                return OutcomeCategory.TLS_FAILURE
            cause = cause.__cause__
        if isinstance(exc, (httpx.ConnectTimeout, httpcore.ConnectTimeout)):
            return OutcomeCategory.CONNECT_TIMEOUT
        if isinstance(exc, (httpx.ReadTimeout, httpcore.ReadTimeout)):
            return OutcomeCategory.READ_TIMEOUT
        if isinstance(exc, (httpx.WriteTimeout, httpcore.WriteTimeout)):
            return OutcomeCategory.WRITE_TIMEOUT
        if isinstance(exc, (httpx.PoolTimeout, httpcore.PoolTimeout)):
            return OutcomeCategory.POOL_TIMEOUT
        if isinstance(exc, (httpx.ConnectError, httpcore.ConnectError)):
            return OutcomeCategory.CONNECTION_FAILURE
        if isinstance(exc, (httpx.NetworkError, httpcore.NetworkError)):
            return OutcomeCategory.NETWORK_FAILURE
        if isinstance(exc, (httpx.TimeoutException, httpcore.TimeoutException)):
            return OutcomeCategory.NETWORK_FAILURE
        return OutcomeCategory.EXECUTION_FAILURE

    @staticmethod
    def _elapsed_ms(started: float) -> int:
        return max(0, int((perf_counter() - started) * 1000))
