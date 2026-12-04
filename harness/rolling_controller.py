"""Docker Compose worker replacement controller for test runs."""
from __future__ import annotations

import argparse, json, subprocess, time
from datetime import UTC, datetime


def _run(*args: str) -> str:
    return subprocess.run(args, check=True, text=True, capture_output=True).stdout


def replace_worker(project: str | None = None, *, grace: int = 35) -> list[dict[str, str]]:
    prefix = ["docker", "compose"] + (["-p", project] if project else [])
    events = []
    def record(action): events.append({"action": action, "at": datetime.now(UTC).isoformat()})
    record("stop_graceful_start"); _run(*prefix, "stop", "-t", str(grace), "delivery-worker"); record("stop_graceful_complete")
    record("replacement_start"); _run(*prefix, "up", "-d", "delivery-worker"); record("replacement_started")
    return events


if __name__ == "__main__":
    parser = argparse.ArgumentParser(); parser.add_argument("--project"); parser.add_argument("--grace", type=int, default=35)
    args = parser.parse_args(); print(json.dumps(replace_worker(args.project, grace=args.grace), indent=2))
