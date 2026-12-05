"""Concurrent two-tenant producer with durable per-event measurement ledger."""
from __future__ import annotations

import argparse
import asyncio
import json
import time
import uuid
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

import httpx


def _now() -> str:
    return datetime.now(UTC).isoformat()


@dataclass
class EventMeasurement:
    correlation_id: str
    tenant: str
    producer_event_id: str
    order_id: str
    sequence: int
    submitted_at: str
    response_at: str | None = None
    accepted: bool = False
    server_event_id: str | None = None
    delivery_ids: list[str] | None = None
    status_code: int | None = None
    error: str | None = None


class MeasurementLedger:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = asyncio.Lock()
        self._file = self.path.open("a", encoding="utf-8")

    async def append(self, item: EventMeasurement) -> None:
        async with self._lock:
            self._file.write(json.dumps(asdict(item), separators=(",", ":")) + "\n")
            self._file.flush()

    def close(self) -> None:
        self._file.close()


def event_stream(tenant: str, count: int, *, orders: int = 1, run_id: str = "run"):
    for index in range(count):
        order = f"phase4a-{run_id}-{tenant}-order-{index % orders}"
        # Each independent ordering key has its own monotonically increasing
        # sequence. Using index % orders here would replay 1..orders and cause
        # legitimate concurrent submissions to be rejected as duplicates.
        sequence = index // orders + 1
        yield EventMeasurement(
            correlation_id=f"phase4a-{tenant}-{uuid.uuid4()}", tenant=tenant,
            producer_event_id=f"phase4a-{tenant}-{uuid.uuid4()}", order_id=order,
            sequence=sequence, submitted_at="",
        )


def lifecycle_event_type(sequence: int) -> str:
    """Map order sequence numbers to a visible order lifecycle."""
    return {1: "ORDER_PAID", 2: "ORDER_SHIPPED", 3: "ORDER_DELIVERED"}.get(sequence, "ORDER_UPDATED")


async def _submit_one(client: httpx.AsyncClient, api_url: str, api_key: str,
                      item: EventMeasurement, ledger: MeasurementLedger) -> None:
    item.submitted_at = _now()
    body = {
        "event_id": item.producer_event_id, "event_type": lifecycle_event_type(item.sequence),
        "order_id": item.order_id, "sequence": item.sequence,
        "payload": {"correlation_id": item.correlation_id, "tenant": item.tenant},
    }
    try:
        response = await client.post(f"{api_url.rstrip('/')}/v1/events",
                                     headers={"X-API-Key": api_key}, json=body)
        item.response_at = _now(); item.status_code = response.status_code
        if response.is_success:
            payload = response.json(); item.accepted = True
            item.server_event_id = payload["event_id"]
            item.delivery_ids = payload.get("delivery_ids", [])
        else:
            item.error = response.text[:1000]
    except Exception as exc:  # record transport errors as measurements
        item.response_at = _now(); item.error = f"{type(exc).__name__}: {exc}"
    await ledger.append(item)


async def run_workload(api_url: str, tenants: dict[str, str], counts: dict[str, int],
                       ledger_path: str, *, concurrency: int = 64, orders: int = 16,
                       request_rate: float = 0.0, run_id: str = "run") -> dict[str, int | float]:
    ledger = MeasurementLedger(ledger_path)
    queue: asyncio.Queue[EventMeasurement] = asyncio.Queue()
    for tenant, count in counts.items():
        for item in event_stream(tenant, count, orders=orders, run_id=run_id): await queue.put(item)
    started = time.monotonic()
    limiter = asyncio.Lock()
    last_request = [0.0]

    async def worker():
        async with httpx.AsyncClient(timeout=60) as client:
            while True:
                try: item = queue.get_nowait()
                except asyncio.QueueEmpty: return
                if request_rate:
                    async with limiter:
                        wait = 1 / request_rate - (time.monotonic() - last_request[0])
                        if wait > 0: await asyncio.sleep(wait)
                        last_request[0] = time.monotonic()
                await _submit_one(client, api_url, tenants[item.tenant], item, ledger)

    await asyncio.gather(*(worker() for _ in range(max(1, concurrency))))
    ledger.close()
    return {"submitted": sum(counts.values()), "elapsed_seconds": time.monotonic() - started,
            "concurrency": concurrency, "request_rate": request_rate}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", required=True); parser.add_argument("--tenant-a-key", required=True)
    parser.add_argument("--tenant-b-key", required=True); parser.add_argument("--ledger", default="phase4a-events.jsonl")
    parser.add_argument("--tenant-a-events", type=int, default=100000); parser.add_argument("--tenant-b-events", type=int, default=10)
    parser.add_argument("--concurrency", type=int, default=64); parser.add_argument("--orders", type=int, default=16)
    parser.add_argument("--run-id", default="run")
    args = parser.parse_args()
    result = asyncio.run(run_workload(args.url, {"A": args.tenant_a_key, "B": args.tenant_b_key},
        {"A": args.tenant_a_events, "B": args.tenant_b_events}, args.ledger,
        concurrency=args.concurrency, orders=args.orders, run_id=args.run_id))
    print(json.dumps(result, indent=2))
