from __future__ import annotations
from dataclasses import dataclass
from uuid import UUID

@dataclass(frozen=True)
class Discrepancy:
    kind: str; identifier: str; detail: str

def reconcile(*, accepted_event_ids: set[UUID], intent_event_ids: set[UUID], intent_ids: set[UUID],
              state_ids: set[UUID], result_ids: set[UUID], dlq_ids: set[UUID], projection_ids: set[UUID]) -> list[Discrepancy]:
    findings: list[Discrepancy] = []
    for event_id in accepted_event_ids - intent_event_ids:
        findings.append(Discrepancy("missing_fanout", str(event_id), "accepted event has no delivery intent"))
    for delivery_id in intent_ids - state_ids:
        findings.append(Discrepancy("missing_state", str(delivery_id), "intent has no state transition"))
    for delivery_id in result_ids - intent_ids:
        findings.append(Discrepancy("orphan_result", str(delivery_id), "result has no intent"))
    for delivery_id in dlq_ids - intent_ids:
        findings.append(Discrepancy("orphan_dlq", str(delivery_id), "DLQ record has no intent"))
    for delivery_id in state_ids ^ projection_ids:
        findings.append(Discrepancy("projection_divergence", str(delivery_id), "projection differs from authoritative state"))
    return findings
