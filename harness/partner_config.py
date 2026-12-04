from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class EndpointBehavior:
    name: str
    mode: str = "healthy"
    delay_seconds: float = 0.0
    failure_probability: float = 0.4
    retry_after_seconds: int = 30
    response_code: int = 500
    available: bool = True
    recover_at: float | None = None
    seed: int = 0
    requests: int = 0
    rng: Any = field(init=False, repr=False)

    def __post_init__(self) -> None:
        import random
        self.rng = random.Random(self.seed)

    def healthy_now(self) -> bool:
        import time
        if self.recover_at is not None and time.time() >= self.recover_at:
            self.available = True
        return self.available
