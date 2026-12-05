"""Calculate per-tenant latency and reconciliation metrics from a workload ledger.

The ledger is the producer-side source for accepted timestamps. Optional partner
receipts add the end-to-end accept-to-HTTPS-receipt measurement.
"""
from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path


def percentile(values: list[float], percentile_value: float) -> float | None:
    if not values:
        return None
    if len(values) == 1:
        return values[0]
    values = sorted(values)
    rank = (len(values) - 1) * percentile_value
    lower = int(rank); upper = min(lower + 1, len(values) - 1)
    return values[lower] + (values[upper] - values[lower]) * (rank - lower)


def summarize(values: list[float]) -> dict[str, float | int | None]:
    return {
        "samples": len(values),
        "p50_ms": round(percentile(values, .50), 3) if values else None,
        "p95_ms": round(percentile(values, .95), 3) if values else None,
        "p99_ms": round(percentile(values, .99), 3) if values else None,
        "max_ms": round(max(values), 3) if values else None,
    }


def iso_delta_ms(start: str, end: str) -> float:
    return (datetime.fromisoformat(end) - datetime.fromisoformat(start)).total_seconds() * 1000


def analyze(ledger_path: str, receipts_path: str | None = None) -> dict:
    ledger = [json.loads(line) for line in Path(ledger_path).read_text().splitlines() if line.strip()]
    receipts = []
    if receipts_path:
        receipts = json.loads(Path(receipts_path).read_text()).get("requests", [])
    receipts_by_event = {}
    receipt_counts = Counter()
    for receipt in receipts:
        event_id = receipt.get("event_id")
        if event_id:
            receipts_by_event[event_id] = receipt
        if receipt.get("delivery_id"):
            receipt_counts[receipt["delivery_id"]] += 1

    ingestion = defaultdict(list)
    delivery = defaultdict(list)
    accepted_ids = set()
    missing = defaultdict(int)
    for row in ledger:
        if row.get("response_at") and row.get("submitted_at"):
            ingestion[row["tenant"]].append(iso_delta_ms(row["submitted_at"], row["response_at"]))
        if not row.get("accepted") or not row.get("server_event_id"):
            continue
        accepted_ids.add(row["server_event_id"])
        receipt = receipts_by_event.get(row["server_event_id"])
        if receipt and receipt.get("received_at"):
            delivery[row["tenant"]].append(iso_delta_ms(row["response_at"], receipt["received_at"]))
        elif receipts_path:
            missing[row["tenant"]] += 1

    tenants = sorted(set(ingestion) | set(delivery))
    return {
        "ledger": ledger_path,
        "receipts": receipts_path,
        "submitted": len(ledger),
        "accepted": sum(bool(row.get("accepted")) for row in ledger),
        "accepted_event_ids": len(accepted_ids),
        "receipt_rows": len(receipts),
        "unique_receipt_delivery_ids": len(receipt_counts),
        "duplicate_receipt_attempts": sum(max(0, count - 1) for count in receipt_counts.values()),
        "tenants": {
            tenant: {
                "ingestion": summarize(ingestion[tenant]),
                "accept_to_delivery": summarize(delivery[tenant]),
                "missing_receipts": missing[tenant],
            }
            for tenant in tenants
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ledger", required=True, help="JSONL workload ledger")
    parser.add_argument("--receipts", help="mock-partner JSON export from /admin/requests")
    parser.add_argument("--output", help="write JSON report to this path")
    args = parser.parse_args()
    report = json.dumps(analyze(args.ledger, args.receipts), indent=2)
    print(report)
    if args.output:
        Path(args.output).write_text(report + "\n", encoding="utf-8")
