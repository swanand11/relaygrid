from __future__ import annotations
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from threading import Lock

@dataclass
class TokenBucket:
    rate: float; burst: float; tokens: float | None = None; updated: datetime | None = None
    def allow(self, now: datetime) -> bool:
        now = now.astimezone(UTC)
        if self.updated is None: self.updated, self.tokens = now, self.burst
        self.tokens = min(self.burst, (self.tokens or 0) + max(0, (now-self.updated).total_seconds()) * self.rate); self.updated = now
        if self.tokens < 1: return False
        self.tokens -= 1; return True

@dataclass
class Circuit:
    threshold: int = 5; open_seconds: float = 30; failures: int = 0; opened_until: datetime | None = None
    def allow(self, now: datetime) -> bool:
        return self.opened_until is None or now >= self.opened_until
    def record(self, success: bool, now: datetime) -> None:
        if success: self.failures = 0; self.opened_until = None
        else:
            self.failures += 1
            if self.failures >= self.threshold: self.opened_until = now + timedelta(seconds=self.open_seconds)

class EndpointControls:
    def __init__(self): self._buckets={}; self._circuits={}; self._lock=Lock()
    def admit(self, endpoint_id: str, *, rate: int, burst: int, now: datetime) -> bool:
        with self._lock: return self._buckets.setdefault(endpoint_id, TokenBucket(rate, burst)).allow(now) and self._circuits.setdefault(endpoint_id, Circuit()).allow(now)
    def record(self, endpoint_id: str, success: bool, now: datetime) -> None:
        with self._lock: self._circuits.setdefault(endpoint_id, Circuit()).record(success, now)
