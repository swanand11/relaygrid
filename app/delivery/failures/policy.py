"""Retry delay and Retry-After parsing policy."""
from __future__ import annotations

import math
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Capped exponential backoff with full jitter, configured from an endpoint."""

    base_delay_ms: int
    max_delay_ms: int
    max_attempts: int
    random_value: Callable[[], float] = random.random

    def __post_init__(self) -> None:
        if self.base_delay_ms < 1 or self.max_delay_ms < self.base_delay_ms:
            raise ValueError("retry delays must be positive and maximum >= base")
        if self.max_attempts < 1:
            raise ValueError("max_attempts must include at least the initial attempt")

    def delay_seconds(self, attempt_number: int) -> float:
        """Return U(0, min(max, base*2**(attempt-1))) seconds."""
        if attempt_number < 1:
            raise ValueError("attempt_number must be positive")
        cap = min(self.max_delay_ms, self.base_delay_ms * (2 ** (attempt_number - 1)))
        sample = min(1.0, max(0.0, self.random_value()))
        return (cap * sample) / 1000

    def next_attempt_at(self, now: datetime, attempt_number: int) -> datetime:
        if now.tzinfo is None or now.utcoffset() is None:
            raise ValueError("now must be timezone-aware")
        return now + timedelta(seconds=self.delay_seconds(attempt_number))

    def retry_after_seconds(
        self,
        value: str | None,
        *,
        now: datetime,
        maximum_seconds: float,
    ) -> float | None:
        """Parse delta-seconds or HTTP-date, clamped to the configured ceiling."""
        if value is None or maximum_seconds <= 0:
            return None
        raw = value.strip()
        if not raw:
            return None
        try:
            seconds = float(raw)
            if not math.isfinite(seconds) or seconds < 0:
                return None
        except ValueError:
            try:
                requested = parsedate_to_datetime(raw)
                if requested.tzinfo is None:
                    requested = requested.replace(tzinfo=UTC)
                seconds = (requested.astimezone(UTC) - now.astimezone(UTC)).total_seconds()
                if seconds < 0:
                    return None
            except (TypeError, ValueError, OverflowError):
                return None
        return min(seconds, maximum_seconds)
