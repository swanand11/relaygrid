from __future__ import annotations
from dataclasses import dataclass, field

@dataclass
class WeightedDeficitFairQueue:
    """Durable-state-compatible weighted deficit round robin.

    The cursor and deficits are serialized as checkpoint records by the caller;
    this class contains no authority in process memory.
    """
    weights: dict[str, int] = field(default_factory=dict)
    deficits: dict[str, int] = field(default_factory=dict)
    cursor: int = 0

    def choose(self, ready: set[str]) -> str | None:
        tenants = sorted(ready)
        if not tenants: return None
        for tenant in tenants: self.deficits[tenant] = self.deficits.get(tenant, 0) + max(1, self.weights.get(tenant, 1))
        selected = max(tenants, key=lambda tenant: (self.deficits[tenant], -tenants.index(tenant)))
        self.deficits[selected] -= len(tenants)
        self.cursor = (tenants.index(selected) + 1) % len(tenants)
        return selected
