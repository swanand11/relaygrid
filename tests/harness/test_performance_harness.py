import asyncio, json
from pathlib import Path
from harness.performance_workload import MeasurementLedger, EventMeasurement, event_stream
from harness.ordering_checker import check_ordering
from harness.reconcile import load_ledger, summarize_receipts, summarize_delivery_records
from harness import rolling_controller


def test_two_tenant_event_streams_have_unique_correlation_ids(tmp_path):
    a = list(event_stream("A", 20, orders=4)); b = list(event_stream("B", 10, orders=2))
    assert len({x.correlation_id for x in a + b}) == 30
    assert {x.tenant for x in a} == {"A"} and {x.tenant for x in b} == {"B"}


def test_event_stream_sequences_are_monotonic_per_ordering_key():
    rows = list(event_stream("A", 32, orders=16))
    grouped = {}
    for row in rows:
        grouped.setdefault(row.order_id, []).append(row.sequence)
    assert all(sequences == [1, 2] for sequences in grouped.values())


def test_ledger_persists_acceptance_and_errors(tmp_path):
    async def run():
        ledger = MeasurementLedger(tmp_path / "events.jsonl")
        await ledger.append(EventMeasurement("c", "A", "p", "o", 1, "t", "t2", True, "e", ["d"]))
        await ledger.append(EventMeasurement("c2", "B", "p2", "o", 1, "t", "t2", False, error="timeout"))
        ledger.close()
    asyncio.run(run()); rows = load_ledger(tmp_path / "events.jsonl")
    assert rows[0]["accepted"] and rows[0]["delivery_ids"] == ["d"] and rows[1]["error"] == "timeout"


def test_ordering_and_duplicate_reports():
    class R:
        endpoint = "e"; tenant_id = "t"; partition_key = "p"
        def __init__(self, seq, did): self.sequence_no, self.delivery_id = seq, did
    report = check_ordering([R(1, "d1"), R(2, "d2"), R(2, "d2")], {"e:t:p": ["d1", "d2"]})
    assert report.passed and report.duplicate_attempts == 1


def test_rolling_controller_records_lifecycle(monkeypatch):
    calls = []
    monkeypatch.setattr(rolling_controller, "_run", lambda *args: calls.append(args) or "")
    events = rolling_controller.replace_worker("test-project", grace=7)
    assert [x["action"] for x in events] == ["stop_graceful_start", "stop_graceful_complete", "replacement_start", "replacement_started"]
    assert calls == [("docker", "compose", "-p", "test-project", "stop", "-t", "7", "delivery-worker"),
                     ("docker", "compose", "-p", "test-project", "up", "-d", "delivery-worker")]


def test_reconciliation_detects_injected_missing_and_duplicate_receipts():
    result = summarize_receipts({"d1", "d2"}, [{"delivery_id": "d1"}, {"delivery_id": "d1"}])
    assert result["missing"] == ["d2"]
    assert result["duplicate_attempts"] == 1


def test_reconciliation_detects_stable_id_and_out_of_order_records():
    result = summarize_delivery_records(
        {"d1", "d2"},
        [{"id": "d1", "status": "DELIVERED"}, {"id": "d2", "status": "PENDING"}],
        [
            {"delivery_id": "d1", "ordering_key": "k", "sequence_no": 2},
            {"delivery_id": "unexpected", "ordering_key": "k", "sequence_no": 1},
        ],
    )
    assert result["missing_receipts"] == ["d2"]
    assert result["duplicate_receipts"] == 0
    assert result["stable_delivery_id_mismatches"] == ["unexpected"]
    assert result["ordering_violations"] == ["k"]


def test_hard_termination_uses_compose_kill_and_restarts(monkeypatch):
    calls = []
    monkeypatch.setattr(rolling_controller, "_run", lambda *args: calls.append(args) or "")
    events = rolling_controller.hard_terminate_worker("test-project")
    assert [x["action"] for x in events] == ["hard_terminate_start", "hard_terminate_complete", "replacement_start", "replacement_started"]
    assert calls == [
        ("docker", "compose", "-p", "test-project", "kill", "-s", "SIGKILL", "delivery-worker"),
        ("docker", "compose", "-p", "test-project", "up", "-d", "delivery-worker"),
    ]
