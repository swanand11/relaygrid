from uuid import uuid4
from app.delivery.kafka_authority.coordinator import KafkaWorkCoordinator

def test_scheduler_can_complete_independent_partition_heads_safely():
    c=KafkaWorkCoordinator({"a":1,"b":1})
    a={"tenant_id":"a","ordering_key":"a:k:e","sequence_no":1,"delivery_id":str(uuid4())}
    b={"tenant_id":"b","ordering_key":"b:k:e","sequence_no":1,"delivery_id":str(uuid4())}
    c.add(a); c.add(b); first=c.choose(); assert first is not None
    c.completed(first.delivery_id); second=c.choose(); assert second is not None and second.delivery_id != first.delivery_id
