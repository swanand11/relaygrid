from uuid import uuid4
from app.delivery.kafka_authority.recovery import reconstruct
from app.delivery.kafka_authority.ordering import OrderingGate
from app.delivery.kafka_authority.fairness import WeightedDeficitFairQueue

def test_reconstruction_is_idempotent_and_terminal_state_is_sticky():
    did = uuid4(); record = {"delivery_id": str(did), "to_state": "DELIVERED", "attempt": 1}
    result = reconstruct([("state", 0, 1, record), ("state", 0, 1, record)])
    assert result.deliveries[did].state.value == "DELIVERED"

def test_ordering_gate_blocks_later_sequence_until_terminal():
    gate = OrderingGate(); first, second = uuid4(), uuid4(); gate.register("k", 1, first); gate.register("k", 2, second)
    assert not gate.may_execute("k", 2); gate.complete(first); assert gate.may_execute("k", 2)

def test_ordering_gate_blocks_unseen_earlier_sequence():
    gate = OrderingGate(); second = uuid4(); first = uuid4()
    gate.register("order:endpoint", 2, second)
    assert not gate.may_execute("order:endpoint", 2)
    gate.register("order:endpoint", 1, first)
    assert gate.may_execute("order:endpoint", 1)
    gate.complete(first)
    assert gate.may_execute("order:endpoint", 2)

def test_fair_queue_serves_small_tenant():
    queue = WeightedDeficitFairQueue({"large": 1, "small": 1}); choices = [queue.choose({"large", "small"}) for _ in range(10)]
    assert "small" in choices[:4]
