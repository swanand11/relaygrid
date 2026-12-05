from __future__ import annotations
import json
from .recovery import StateReconstruction

def bootstrap_state(bootstrap: str, *, group_id: str = "relaygrid-state-bootstrap-v2") -> StateReconstruction:
    """Replay the durable state topic before delivery execution starts."""
    from kafka import KafkaConsumer
    from .contracts import TOPICS
    consumer = KafkaConsumer(TOPICS["state"], bootstrap_servers=bootstrap, group_id=group_id,
                             enable_auto_commit=False, auto_offset_reset="earliest")
    result = StateReconstruction()
    try:
        idle = 0
        while idle < 3:
            records = consumer.poll(1000)
            if not records: idle += 1; continue
            idle = 0
            for _, messages in records.items():
                for message in messages:
                    result.apply(json.loads(message.value), topic=message.topic, partition=message.partition, offset=message.offset)
        return result
    finally: consumer.close()
