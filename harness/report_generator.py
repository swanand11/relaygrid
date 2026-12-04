from __future__ import annotations

import json
from datetime import UTC, datetime


def write_report(path: str, *, config: dict, report: dict) -> None:
    with open(path, "w", encoding="utf-8") as output:
        json.dump({"generated_at": datetime.now(UTC).isoformat(), "config": config, "report": report}, output, indent=2, default=str)
