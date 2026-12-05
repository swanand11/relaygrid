import json
from scripts.analyze_latency import analyze


def test_latency_analysis_reconciles_per_tenant(tmp_path):
    ledger = tmp_path / "events.jsonl"
    ledger.write_text(json.dumps({"tenant":"B","submitted_at":"2026-01-01T00:00:00+00:00","response_at":"2026-01-01T00:00:00.100000+00:00","accepted":True,"server_event_id":"e1"}) + "\n")
    receipts = tmp_path / "receipts.json"
    receipts.write_text(json.dumps({"requests":[{"event_id":"e1","delivery_id":"d1","received_at":"2026-01-01T00:00:00.350000+00:00"}]}))
    result = analyze(str(ledger), str(receipts))
    assert result["tenants"]["B"]["ingestion"]["p95_ms"] == 100.0
    assert result["tenants"]["B"]["accept_to_delivery"]["p95_ms"] == 250.0
    assert result["tenants"]["B"]["missing_receipts"] == 0
