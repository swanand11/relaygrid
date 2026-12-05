from uuid import uuid4
from app.delivery.kafka_authority.replay import replay_dlq

class Future:
    def get(self, timeout): return self
class Producer:
    def __init__(self): self.values=[]
    def send(self, topic, **kwargs): self.values.append((topic, kwargs)); return Future()

def test_replay_reuses_delivery_identity():
    delivery_id, event_id = uuid4(), uuid4(); p=Producer()
    replay_dlq({"delivery_id": str(delivery_id), "event_id": str(event_id), "tenant_id": str(uuid4()), "partition_key": "k", "endpoint_id": str(uuid4())}, actor="op", reason="repair", producer=p)
    assert all(str(delivery_id) in str(value) for _, value in p.values)
