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


def hard_terminate_worker(project: str | None = None) -> list[dict[str, str]]:
    """Kill the container (SIGKILL), then start a replacement.

    This deliberately uses Compose ``kill`` rather than the worker's graceful
    shutdown path so lease expiry and recovery are exercised by the real
    container lifecycle.
    """
    prefix = ["docker", "compose"] + (["-p", project] if project else [])
    events: list[dict[str, str]] = []

    def record(action: str) -> None:
        events.append({"action": action, "at": datetime.now(UTC).isoformat()})

    record("hard_terminate_start")
    _run(*prefix, "kill", "-s", "SIGKILL", "delivery-worker")
    record("hard_terminate_complete")
    record("replacement_start")
    _run(*prefix, "up", "-d", "delivery-worker")
    record("replacement_started")
    return events


def rolling_replace(project: str | None = None, *, grace: int = 35) -> list[dict[str, str]]:
    """Record a graceful replacement followed by an explicit hard kill cycle."""
    return replace_worker(project, grace=grace) + hard_terminate_worker(project)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(); parser.add_argument("--project"); parser.add_argument("--grace", type=int, default=35); parser.add_argument("--hard", action="store_true")
    args = parser.parse_args(); action = hard_terminate_worker if args.hard else replace_worker
    print(json.dumps(action(args.project, grace=args.grace) if not args.hard else action(args.project), indent=2))
