from __future__ import annotations

import random
import time
import uuid
from dataclasses import dataclass
from typing import Any
import httpx


LIFECYCLE = ("ORDER_CREATED", "ORDER_PAID", "ORDER_SHIPPED", "ORDER_DELIVERED")


@dataclass
class GeneratorConfig:
    tenants: int = 1
    orders: int = 1
    events_per_order: int = 4
    rate: float = 0.0
    seed: int = 0


def generate_events(config: GeneratorConfig):
    rng = random.Random(config.seed)
    for tenant in range(config.tenants):
        for order in range(config.orders):
            order_id = f"harness-tenant-{tenant}-order-{order}"
            sequence = list(range(1, config.events_per_order + 1))
            for seq in sequence:
                yield {
                    "event_id": f"harness-{uuid.uuid4()}", "event_type": LIFECYCLE[(seq - 1) % len(LIFECYCLE)],
                    "order_id": order_id, "sequence": seq, "payload": {"tenant": tenant, "order": order},
                }
                if config.rate: time.sleep(1 / config.rate)


def submit_events(base_url: str, api_key: str, config: GeneratorConfig) -> list[dict[str, Any]]:
    results = []
    with httpx.Client(base_url=base_url, timeout=30) as client:
        for event in generate_events(config):
            results.append(client.post("/v1/events", headers={"X-API-Key": api_key}, json=event).json())
    return results
