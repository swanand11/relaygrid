"""Validated environment configuration for the delivery worker."""
from __future__ import annotations

import base64
import binascii
import os
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class WorkerConfig:
    database_url: str
    signing_key_b64: str
    max_in_flight: int = 16
    lease_seconds: float = 30
    lease_renew_interval_seconds: float = 8
    http_timeout_seconds: float = 20
    shutdown_grace_seconds: float = 30
    recovery_interval_seconds: float = 5
    recovery_batch_size: int = 100
    poll_min_seconds: float = 0.05
    poll_max_seconds: float = 0.5
    kafka_bootstrap_servers: str = "localhost:29092"
    kafka_topic: str = "relaygrid.delivery-intents.v2"
    kafka_group_id: str = "relaygrid-delivery-workers"
    host: str = "0.0.0.0"
    port: int = 8000

    @classmethod
    def from_environment(cls) -> WorkerConfig:
        config = cls(
            database_url=os.getenv("DATABASE_URL", ""),
            signing_key_b64=os.getenv("ENDPOINT_SIGNING_ENCRYPTION_KEY_B64", ""),
            max_in_flight=_int("WORKER_MAX_IN_FLIGHT", 16),
            lease_seconds=_float("WORKER_LEASE_SECONDS", 30),
            lease_renew_interval_seconds=_float("WORKER_LEASE_RENEW_INTERVAL_SECONDS", 8),
            http_timeout_seconds=_float("WORKER_HTTP_TIMEOUT_SECONDS", 20),
            shutdown_grace_seconds=_float("WORKER_SHUTDOWN_GRACE_SECONDS", 30),
            recovery_interval_seconds=_float("WORKER_RECOVERY_INTERVAL_SECONDS", 5),
            recovery_batch_size=_int("WORKER_RECOVERY_BATCH_SIZE", 100),
            poll_min_seconds=_float("WORKER_POLL_MIN_SECONDS", 0.05),
            poll_max_seconds=_float("WORKER_POLL_MAX_SECONDS", 0.5),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092"),
            kafka_topic=os.getenv("KAFKA_DELIVERY_INTENT_TOPIC", "relaygrid.delivery-intents.v2"),
            kafka_group_id=os.getenv("KAFKA_CONSUMER_GROUP_ID", "relaygrid-delivery-workers"),
            host=os.getenv("WORKER_HOST", "0.0.0.0"),
            port=_int("WORKER_PORT", 8000),
        )
        config.validate()
        return config

    def validate(self) -> None:
        if not self.database_url:
            raise ValueError("DATABASE_URL is required")
        if not self.signing_key_b64:
            raise ValueError("ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 is required")
        try:
            key = base64.b64decode(self.signing_key_b64, validate=True)
        except (ValueError, binascii.Error) as exc:
            raise ValueError("ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 must be valid base64") from exc
        if len(key) != 32:
            raise ValueError("ENDPOINT_SIGNING_ENCRYPTION_KEY_B64 must decode to 32 bytes")
        positive = {
            "WORKER_MAX_IN_FLIGHT": self.max_in_flight,
            "WORKER_LEASE_SECONDS": self.lease_seconds,
            "WORKER_LEASE_RENEW_INTERVAL_SECONDS": self.lease_renew_interval_seconds,
            "WORKER_HTTP_TIMEOUT_SECONDS": self.http_timeout_seconds,
            "WORKER_RECOVERY_INTERVAL_SECONDS": self.recovery_interval_seconds,
            "WORKER_RECOVERY_BATCH_SIZE": self.recovery_batch_size,
            "WORKER_POLL_MIN_SECONDS": self.poll_min_seconds,
            "WORKER_POLL_MAX_SECONDS": self.poll_max_seconds,
            "WORKER_PORT": self.port,
        }
        if any(value <= 0 for value in positive.values()):
            raise ValueError("worker numeric settings must be positive")
        if self.shutdown_grace_seconds < 0:
            raise ValueError("WORKER_SHUTDOWN_GRACE_SECONDS cannot be negative")
        if self.lease_renew_interval_seconds >= self.lease_seconds:
            raise ValueError("lease renewal interval must be shorter than the lease")
        if self.shutdown_grace_seconds < self.http_timeout_seconds:
            raise ValueError("shutdown grace must be at least the HTTP timeout")
        if self.poll_min_seconds > self.poll_max_seconds:
            raise ValueError("minimum poll delay cannot exceed maximum poll delay")
        if self.port > 65535:
            raise ValueError("WORKER_PORT must be at most 65535")


def _int(name: str, default: int) -> int:
    return int(os.getenv(name, str(default)))


def _float(name: str, default: float) -> float:
    return float(os.getenv(name, str(default)))
