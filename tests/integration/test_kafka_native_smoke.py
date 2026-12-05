"""Live two-plane smoke test; requires Compose and RELAYGRID_TEST_API_KEY."""
import json, os, uuid
import httpx
import pytest
from kafka import KafkaConsumer

pytestmark = pytest.mark.skipif(not os.getenv("RELAYGRID_TEST_API_KEY"), reason="RELAYGRID_TEST_API_KEY required")

def test_api_acknowledges_and_publishes_v2_event():
    event_id = f"smoke-{uuid.uuid4()}"; idem = f"smoke-idem-{uuid.uuid4()}"
    body = {"event_id": event_id, "event_type": "ORDER_PAID", "order_id": f"smoke-{uuid.uuid4()}", "sequence": 1, "payload": {"smoke": True}}
    consumer = KafkaConsumer("relaygrid.events.v2", bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"), group_id=f"smoke-{uuid.uuid4()}", auto_offset_reset="latest", consumer_timeout_ms=10000)
    consumer.poll(timeout_ms=1000)
    response = httpx.post("http://app:8000/v1/events", headers={"X-API-Key": os.environ["RELAYGRID_TEST_API_KEY"], "Idempotency-Key": idem}, json=body, timeout=30)
    assert response.status_code == 202, response.text
    assert response.json()["status"] == "accepted"
    try:
        found = any(json.loads(message.value).get("event_id") == response.json()["event_id"] for message in consumer)
        assert found
    finally: consumer.close()
