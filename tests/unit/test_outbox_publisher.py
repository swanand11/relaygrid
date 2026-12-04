import uuid

from app.services.outbox_publisher import (
    ClaimedOutbox,
    KafkaProducerAdapter,
    OutboxPublisher,
)


class FakeProducer:
    def __init__(self, fail=False):
        self.fail = fail
        self.messages = []
        self.closed = False

    def send(self, topic, *, key, value, timeout):
        self.messages.append((topic, key, value, timeout))
        if self.fail:
            raise TimeoutError("broker timeout")

    def close(self, timeout=None):
        self.closed = True


def test_stable_message_contract_and_topic_key():
    claim = ClaimedOutbox(uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), "EVENT_ACCEPTED", uuid.uuid4())
    producer = FakeProducer()
    publisher = OutboxPublisher(None, producer, topic="relaygrid.events")
    key, payload = publisher.message(claim)
    assert key == str(claim.event_id).encode()
    assert payload == (f'{{"outbox_id":"{claim.id}","event_id":"{claim.event_id}",'
                       f'"tenant_id":"{claim.tenant_id}","message_type":"EVENT_ACCEPTED"}}').encode()


def test_ack_before_marking_and_failure_does_not_mark(monkeypatch):
    claim = ClaimedOutbox(uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), "EVENT_ACCEPTED", uuid.uuid4())
    order = []
    monkeypatch.setattr("app.services.outbox_publisher.mark_published", lambda factory, c: order.append("mark") or True)
    monkeypatch.setattr("app.services.outbox_publisher.release_claim", lambda factory, c: order.append("release") or True)
    class OrderedProducer(FakeProducer):
        def send(self, *args, **kwargs):
            order.append("ack")
    publisher = OutboxPublisher(None, OrderedProducer(), topic="topic")
    assert publisher.publish_claim(claim)
    assert order == ["ack", "mark"]

    order.clear()
    assert not OutboxPublisher(None, FakeProducer(fail=True), topic="topic").publish_claim(claim)
    assert order == ["release"]


def test_db_mark_failure_leaves_claim_and_stable_retry_identity(monkeypatch):
    claim = ClaimedOutbox(uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), "EVENT_ACCEPTED", uuid.uuid4())
    seen = []
    class Producer(FakeProducer):
        def send(self, topic, *, key, value, timeout):
            seen.append((topic, key, value))
    monkeypatch.setattr("app.services.outbox_publisher.mark_published", lambda *_: (_ for _ in ()).throw(RuntimeError()))
    publisher = OutboxPublisher(None, Producer(), topic="relaygrid.events")
    assert not publisher.publish_claim(claim)
    publisher.publish_claim(claim)
    assert seen[0] == seen[1]


def test_publisher_closes_producer():
    producer = FakeProducer()
    OutboxPublisher(None, producer, topic="topic").close()
    assert producer.closed


def test_kafka_adapter_waits_for_broker_ack_with_bounded_timeout():
    calls = []

    class Future:
        def get(self, *, timeout):
            calls.append(("ack", timeout))
            return "metadata"

    class AsyncKafkaProducer:
        def send(self, topic, *, key, value):
            calls.append(("send", topic, key, value))
            return Future()

    adapter = KafkaProducerAdapter(AsyncKafkaProducer())
    result = adapter.send("relaygrid.events", key=b"k", value=b"v", timeout=2.5)
    assert result == "metadata"
    assert calls == [("send", "relaygrid.events", b"k", b"v"), ("ack", 2.5)]
