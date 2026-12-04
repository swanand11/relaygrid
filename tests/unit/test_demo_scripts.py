import json

import pytest

from scripts.mock_producer import build_events, load_tenants


def test_mock_events_follow_ingestion_schema_and_order_per_partition():
    events = build_events("demo-shop-01", 5)
    assert len(events) == 5
    assert [event["event_type"] for event in events] == [
        "order.created", "order.created", "order.updated", "order.updated", "order.updated"
    ]
    assert len({event["event_id"] for event in events}) == 5
    by_order = {}
    for event in events:
        assert set(event) == {"event_id", "event_type", "order_id", "sequence", "payload", "occurred_at"}
        by_order.setdefault(event["order_id"], []).append(event["sequence"])
    assert list(by_order.values()) == [[1, 2, 3], [1, 2]]


def test_credentials_loader_requires_thirty_distinct_keys(tmp_path):
    path = tmp_path / "credentials.json"
    path.write_text(json.dumps({"tenants": [
        {"tenant_name": f"demo-shop-{i:02d}", "api_key": f"key-{i}", "tenant_id": str(i)}
        for i in range(1, 31)
    ]}))
    assert len(load_tenants(path)) == 30
    path.write_text(json.dumps({"tenants": []}))
    with pytest.raises(ValueError):
        load_tenants(path)
