from __future__ import annotations

from dataclasses import dataclass, asdict
from collections import defaultdict, Counter
from typing import Iterable


@dataclass
class OrderingReport:
    expected_unique: int
    received_unique: int
    http_attempts: int
    missing_deliveries: list[str]
    duplicate_attempts: int
    out_of_order_violations: list[str]
    per_key: dict[str, bool]
    passed: bool

    def as_dict(self): return asdict(self)


def check_ordering(records: Iterable, expected: dict[str, list[str]]) -> OrderingReport:
    grouped = defaultdict(list)
    for record in records:
        key = f"{record.endpoint}:{record.tenant_id}:{record.partition_key}"
        grouped[key].append(record)
    missing, violations, per_key = [], [], {}
    for key, expected_ids in expected.items():
        observed = grouped.get(key, [])
        ids = [r.delivery_id for r in observed]
        missing.extend(x for x in expected_ids if x not in ids)
        sequences = [r.sequence_no for r in observed]
        ok = sequences == sorted(sequences)
        per_key[key] = ok
        if not ok: violations.append(key)
    counts = Counter(r.delivery_id for rows in grouped.values() for r in rows if r.delivery_id)
    return OrderingReport(sum(map(len, expected.values())), len({x for rows in grouped.values() for x in [r.delivery_id for r in rows]}),
        sum(len(rows) for rows in grouped.values()), missing, sum(max(0, n - 1) for n in counts.values()), violations,
        per_key, not missing and not violations)
