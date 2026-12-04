from __future__ import annotations

from dataclasses import dataclass


@dataclass
class InvariantFailure:
    invariant: str
    identifier: str
    detail: str


def check_invariants(*, events, deliveries, records) -> list[InvariantFailure]:
    failures = []
    event_ids = {str(e.id) for e in events}
    logical = {(str(d.event_id), str(d.endpoint_id)) for d in deliveries}
    if len(logical) != len(deliveries):
        failures.append(InvariantFailure("unique logical delivery", "deliveries", "duplicate event/endpoint pair"))
    for d in deliveries:
        if str(d.event_id) not in event_ids:
            failures.append(InvariantFailure("durable event", str(d.id), "event row missing"))
    for delivery_id, group in _group(records, lambda r: r.delivery_id).items():
        if len({r.delivery_id for r in group}) != 1:
            failures.append(InvariantFailure("stable delivery ID", delivery_id, "attempts used different IDs"))
    return failures


def _group(values, key):
    result = {}
    for value in values:
        result.setdefault(key(value), []).append(value)
    return result.items()
