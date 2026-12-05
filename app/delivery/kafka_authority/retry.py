from __future__ import annotations
import random
from datetime import UTC, datetime, timedelta

def next_attempt_at(now: datetime, attempt: int, *, base_seconds: float = 1, maximum_seconds: float = 300,
                    retry_after_seconds: float | None = None, jitter: float = .2, rng=random.random) -> datetime:
    delay = retry_after_seconds if retry_after_seconds is not None else min(maximum_seconds, base_seconds * (2 ** max(0, attempt - 1)))
    delay *= 1 + ((rng() * 2 - 1) * jitter)
    return now.astimezone(UTC) + timedelta(seconds=max(0, delay))
