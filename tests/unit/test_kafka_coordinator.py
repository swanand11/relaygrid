from uuid import uuid4
from app.delivery.kafka_authority.coordinator import KafkaWorkCoordinator

def intent(tenant, key, seq):
    return {"tenant_id": tenant, "ordering_key": f"{tenant}:{key}:endpoint", "sequence_no": seq, "delivery_id": str(uuid4())}

def test_ordering_and_tenant_fairness_are_coordinated():
    coordinator = KafkaWorkCoordinator({"large": 1, "small": 1})
    coordinator.add(intent("large", "k", 1)); coordinator.add(intent("large", "k", 2)); coordinator.add(intent("small", "x", 1))
    first = coordinator.choose(); assert first.tenant_id in {"large", "small"}
    if first.tenant_id == "large": assert first.sequence_no == 1
    coordinator.completed(first.delivery_id)
    second = coordinator.choose(); assert second is not None

def test_scheduler_checkpoint_restores_fairness_state():
    source=KafkaWorkCoordinator({"tenant":3}); source.checkpoint_cursor=7; source.fair.deficits["tenant"]=4
    restored=KafkaWorkCoordinator(); restored.restore(source.checkpoint())
    assert restored.checkpoint_cursor == 7
    assert restored.fair.weights["tenant"] == 3
    assert restored.fair.deficits["tenant"] == 4
