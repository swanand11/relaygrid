"""Small, non-acceptance verification for a provisioned Phase 4A environment."""
from __future__ import annotations

import argparse, asyncio, json, uuid
from pathlib import Path
import httpx
from sqlalchemy import create_engine, select
from sqlalchemy.orm import Session
from app.models import Event
from harness.performance_workload import MeasurementLedger, EventMeasurement, _submit_one


async def verify(api_url: str, partner_url: str, database_url: str, metadata: str, ledger_path: str, ca_file: str | None = None) -> dict:
    data = json.loads(Path(metadata).read_text()); tenants = data["tenants"]
    ledger_file = Path(ledger_path)
    if ledger_file.exists():
        ledger_file.unlink()
    # Configure only generated endpoint identities; secrets never enter output.
    async with httpx.AsyncClient(timeout=30, verify=ca_file or True) as client:
        for label, row in tenants.items():
            response = await client.post(f"{partner_url}/admin/endpoints/{label}", json={
                "mode": "healthy", "keys_b64": {row["key_id"]: row["secret_b64"]},
            })
            response.raise_for_status()
        ledger = MeasurementLedger(ledger_path)
        items = []
        for label in ("A", "B"):
            items.append(EventMeasurement(
                correlation_id=f"phase4a-check-{label}", tenant=label,
                producer_event_id=f"phase4a-check-{label}-{uuid.uuid4()}", order_id=f"phase4a-check-order-{label}-{uuid.uuid4()}",
                sequence=1, submitted_at="",
            ))
        await asyncio.gather(*(_submit_one(client, api_url, tenants[item.tenant]["api_key"], item, ledger) for item in items))
        ledger.close()
    rows = [json.loads(line) for line in Path(ledger_path).read_text().splitlines()]
    event_ids = [row["server_event_id"] for row in rows if row["accepted"]]
    with Session(create_engine(database_url, pool_pre_ping=True)) as session:
        accepted_timestamps = {str(event.id): event.accepted_at.isoformat() for event in session.scalars(select(Event).where(Event.id.in_(event_ids))).all()}
    expected = sum(len(row.get("delivery_ids") or []) for row in rows if row.get("accepted"))
    receipts = []
    for _ in range(20):
        receipts = (await _get_receipts(partner_url, ca_file))["requests"]
        if len({item.get("delivery_id") for item in receipts if item.get("delivery_id")}) >= expected:
            break
        await asyncio.sleep(0.5)
    receipt_ids = {item["delivery_id"] for item in receipts if item.get("delivery_id")}
    return {"credentials_verified": all(row["accepted"] for row in rows), "events_submitted": len(rows),
            "unique_correlation_ids": len({row["correlation_id"] for row in rows}),
            "server_acceptance_timestamps": len(accepted_timestamps),
            "delivery_ids_returned": sum(len(row.get("delivery_ids") or []) for row in rows),
            "partner_receipts": len(receipt_ids), "receipt_delivery_ids": sorted(receipt_ids)}


async def _get_receipts(url: str, ca_file: str | None = None):
    async with httpx.AsyncClient(timeout=30, verify=ca_file or True) as client:
        response = await client.get(f"{url}/admin/requests"); response.raise_for_status(); return response.json()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(); parser.add_argument("--url", required=True); parser.add_argument("--partner", required=True); parser.add_argument("--database-url", required=True); parser.add_argument("--metadata", required=True); parser.add_argument("--ledger", required=True); parser.add_argument("--ca-file")
    args = parser.parse_args()
    print(json.dumps(asyncio.run(verify(args.url, args.partner, args.database_url, args.metadata, args.ledger, args.ca_file)), indent=2))
