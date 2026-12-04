from __future__ import annotations

from collections import Counter
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from threading import Lock
from typing import Any


@dataclass
class RecordedRequest:
    endpoint: str
    delivery_id: str | None
    event_id: str | None
    tenant_id: str | None
    partition_key: str | None
    sequence_no: int | None
    event_type: str | None
    body: bytes
    headers: dict[str, str]
    received_at: str
    completed_at: str | None
    response_status: int | None
    signature_valid: bool
    signature_key_ids: list[str]

    def json(self) -> dict[str, Any]:
        value = asdict(self)
        value["body"] = self.body.decode("utf-8", errors="replace")
        return value


class RequestRecorder:
    def __init__(self) -> None:
        self._lock = Lock()
        self.requests: list[RecordedRequest] = []

    def add(self, request: RecordedRequest) -> None:
        with self._lock:
            self.requests.append(request)

    def snapshot(self) -> list[RecordedRequest]:
        with self._lock:
            return list(self.requests)

    def reset(self) -> None:
        with self._lock:
            self.requests.clear()

    def unique_delivery_ids(self) -> set[str]:
        return {r.delivery_id for r in self.snapshot() if r.delivery_id}

    def duplicates(self) -> Counter[str]:
        return Counter(r.delivery_id for r in self.snapshot() if r.delivery_id)

    def query(self, **filters: str) -> list[RecordedRequest]:
        return [r for r in self.snapshot() if all(getattr(r, k) == v for k, v in filters.items())]


def now_iso() -> str:
    return datetime.now(UTC).isoformat()
