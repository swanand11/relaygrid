from datetime import UTC, datetime, timedelta

from fastapi.testclient import TestClient

from harness.mock_partner import app, behaviors, recorder, secrets
from harness.ordering_checker import check_ordering
from harness.signatures import verify_received_signatures


def _signature(secret, timestamp, body, path=b"/partner/x/deliver"):
    import hashlib, hmac
    value = timestamp.encode() + b"\nPOST\n" + path + b"\n" + body
    return hmac.new(secret, value, hashlib.sha256).hexdigest()


def test_hmac_correct_modified_unknown_expired_and_rotation():
    now = datetime.now(UTC).isoformat().replace("+00:00", "Z")
    body = b'{"delivery_id":"d"}'
    keys = {"old": (b"old", None), "new": (b"new", None), "expired": (b"bad", datetime.now(UTC) - timedelta(minutes=1))}
    good = "v1;key_id=old;algorithm=hmac-sha256;signature=" + _signature(b"old", now, body)
    assert verify_received_signatures(method="POST", path_and_query=b"/partner/x/deliver", timestamp=now, body=body, signature_headers=[good], keys=keys)[0]
    assert not verify_received_signatures(method="POST", path_and_query=b"/partner/x/deliver", timestamp=now, body=b"changed", signature_headers=[good], keys=keys)[0]
    unknown = good.replace("key_id=old", "key_id=unknown")
    assert not verify_received_signatures(method="POST", path_and_query=b"/partner/x/deliver", timestamp=now, body=body, signature_headers=[unknown], keys=keys)[0]
    expired = "v1;key_id=expired;algorithm=hmac-sha256;signature=" + _signature(b"bad", now, body)
    assert not verify_received_signatures(method="POST", path_and_query=b"/partner/x/deliver", timestamp=now, body=body, signature_headers=[expired], keys=keys)[0]
    rotated = [good, "v1;key_id=new;algorithm=hmac-sha256;signature=" + _signature(b"new", now, body)]
    assert verify_received_signatures(method="POST", path_and_query=b"/partner/x/deliver", timestamp=now, body=body, signature_headers=rotated, keys=keys)[0]


def test_mock_partner_records_attempts_and_duplicates():
    recorder.reset(); behaviors.clear(); secrets["healthy"] = {"key": (b"secret", None)}
    client = TestClient(app)
    response = client.post("/partner/healthy/deliver", content=b"{}", headers={"X-RelayGrid-Timestamp": datetime.now(UTC).isoformat().replace("+00:00", "Z"), "X-RelayGrid-Signature": "bad", "X-RelayGrid-Delivery-Id": "d"})
    assert response.status_code == 401
    assert len(recorder.snapshot()) == 1


def test_ordering_checker_detects_inversion_and_duplicates():
    class R:
        endpoint = "e"; tenant_id = "t"; partition_key = "p"
        def __init__(self, seq, did): self.sequence_no, self.delivery_id = seq, did
    report = check_ordering([R(2, "d2"), R(1, "d1"), R(2, "d2")], {"e:t:p": ["d1", "d2"]})
    assert not report.passed and report.out_of_order_violations and report.duplicate_attempts == 1
