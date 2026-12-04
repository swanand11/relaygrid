"""Send a low-volume happy-path demo through the real RelayGrid HTTP API."""
import argparse
import json
import os
import random
import sys
import time
import uuid
from collections import Counter, defaultdict
from datetime import datetime, timezone
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CREDENTIALS = ROOT / ".secrets" / "demo_tenants.json"


def load_tenants(path: Path) -> list[dict[str, str]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    tenants = data.get("tenants")
    if not isinstance(tenants, list) or len(tenants) != 30:
        raise ValueError("Credentials file must contain exactly 30 tenants")
    if len({item.get("api_key") for item in tenants}) != 30:
        raise ValueError("Credentials file must contain 30 distinct API keys")
    return tenants


def build_events(tenant_name: str, count: int) -> list[dict]:
    events = []
    order_count = min(2, count)
    sequences = defaultdict(int)
    for index in range(count):
        order_index = index % order_count
        order_id = f"order-{tenant_name}-{1001 + order_index}"
        sequences[order_id] += 1
        sequence = sequences[order_id]
        created = sequence == 1
        amount = round(random.uniform(450.0, 18000.0), 2)
        event_type = "order.created" if created else "order.updated"
        events.append({
            "event_id": f"{tenant_name}-{uuid.uuid4()}",
            "event_type": event_type,
            "order_id": order_id,
            "sequence": sequence,
            "payload": {
                "order_id": order_id,
                "customer_id": f"customer-{random.randint(100, 999)}",
                "amount": amount,
                "currency": "INR",
                "status": "created" if created else "updated",
                "items": [{"product_id": f"product-{random.randint(100, 199)}",
                           "quantity": random.randint(1, 3), "price": amount}],
            },
            "occurred_at": datetime.now(timezone.utc).isoformat(),
        })
    return events


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events-per-tenant", type=int, default=5)
    parser.add_argument("--timeout", type=float, default=10.0)
    parser.add_argument("--delay", type=float, default=0.0)
    parser.add_argument("--url", default=os.getenv("RELAYGRID_URL", "http://localhost:8000"))
    parser.add_argument("--credentials", type=Path, default=DEFAULT_CREDENTIALS)
    args = parser.parse_args()
    if args.events_per_tenant < 1 or args.events_per_tenant > 100:
        parser.error("--events-per-tenant must be between 1 and 100 (happy-path demo only)")
    if args.timeout <= 0 or args.delay < 0:
        parser.error("timeout must be positive and delay cannot be negative")

    try:
        tenants = load_tenants(args.credentials)
    except Exception as exc:
        raise SystemExit(f"Could not load demo credentials: {exc}") from None

    counts = defaultdict(lambda: {"accepted": 0, "failed": 0})
    statuses = Counter()
    attempted = successful = failed = 0
    latencies = []
    started = time.monotonic()
    url = args.url.rstrip("/") + "/v1/events"
    with httpx.Client(timeout=args.timeout) as client:
        for tenant in tenants:
            name = tenant["tenant_name"]
            for body in build_events(name, args.events_per_tenant):
                attempted += 1
                request_started = time.monotonic()
                try:
                    response = client.post(url, headers={"X-API-Key": tenant["api_key"]}, json=body)
                    elapsed = time.monotonic() - request_started
                    latencies.append(elapsed)
                    statuses[response.status_code] += 1
                    accepted = response.status_code == 202 and response.json().get("duplicate") is False
                    if accepted:
                        successful += 1
                        counts[name]["accepted"] += 1
                    else:
                        failed += 1
                        counts[name]["failed"] += 1
                        print(f"{name}: request failed with HTTP {response.status_code}")
                except (httpx.TimeoutException, httpx.ConnectError, httpx.RequestError) as exc:
                    failed += 1
                    counts[name]["failed"] += 1
                    print(f"{name}: request failed ({type(exc).__name__})")
                if args.delay:
                    time.sleep(args.delay)

    duration = time.monotonic() - started
    average = sum(latencies) / len(latencies) if latencies else 0.0
    print("\nRELAYGRID MOCK PRODUCER SUMMARY")
    print(f"Tenants loaded: {len(tenants)}")
    print(f"Total events attempted: {attempted}")
    print(f"Successful responses: {successful}")
    print(f"Failed responses: {failed}")
    print(f"HTTP status codes: {dict(sorted(statuses.items()))}")
    print(f"Total execution time: {duration:.2f} seconds")
    print(f"Average request latency: {average * 1000:.1f} ms")
    print("Per-tenant summary:")
    for name in sorted(counts):
        print(f"{name}: {counts[name]['accepted']} accepted, {counts[name]['failed']} failed")
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
