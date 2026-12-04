"""Reconcile the producer ledger, database delivery state, and partner receipts."""
from __future__ import annotations

import argparse, json
from collections import Counter, defaultdict
from datetime import datetime
from pathlib import Path
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session

from app.models import Delivery, DeliveryStatus, Event


def load_ledger(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def summarize_receipts(expected_delivery_ids: set[str], receipts: list[dict]) -> dict:
    counts = Counter(row.get("delivery_id") for row in receipts if row.get("delivery_id"))
    observed = set(counts)
    return {
        "expected": len(expected_delivery_ids),
        "unique_received": len(observed),
        "missing": sorted(expected_delivery_ids - observed),
        "duplicate_attempts": sum(max(0, count - 1) for count in counts.values()),
    }


def reconcile(database_url: str, ledger_path: str, receipts_path: str) -> dict:
    ledger = load_ledger(ledger_path)
    receipts = json.loads(Path(receipts_path).read_text()).get("requests", [])
    accepted = {row["server_event_id"]: row for row in ledger if row["accepted"] and row.get("server_event_id")}
    receipt_by_delivery = Counter(row.get("delivery_id") for row in receipts)
    delivery_ids = {row.get("delivery_id") for row in receipts if row.get("delivery_id")}
    with Session(create_engine(database_url, pool_pre_ping=True)) as session:
        deliveries = list(session.scalars(select(Delivery).where(Delivery.event_id.in_(list(
            session.scalars(select(Event.id).where(Event.id.in_(list(accepted)))).all()
        )))).all()) if accepted else []
    expected = len(deliveries)
    successful = sum(1 for row in deliveries if row.status == DeliveryStatus.DELIVERED)
    pending = sum(1 for row in deliveries if row.status in (DeliveryStatus.PENDING, DeliveryStatus.PROCESSING, DeliveryStatus.RETRY_WAIT))
    dlq = sum(1 for row in deliveries if row.status == DeliveryStatus.DLQ)
    return {"events_accepted": len(accepted), "deliveries_expected": expected,
            "successful_deliveries": successful, "pending_deliveries": pending,
            "dlq_deliveries": dlq, "unique_partner_delivery_ids": len(delivery_ids),
            "duplicate_http_receipts": sum(max(0, n - 1) for n in receipt_by_delivery.values()),
            "missing_partner_receipts": max(0, successful - len(delivery_ids)),
            "ledger_rejected_or_errored": sum(1 for row in ledger if not row["accepted"])}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(); parser.add_argument("--database-url", required=True)
    parser.add_argument("--ledger", required=True); parser.add_argument("--receipts", required=True)
    args = parser.parse_args(); print(json.dumps(reconcile(args.database_url, args.ledger, args.receipts), indent=2))
