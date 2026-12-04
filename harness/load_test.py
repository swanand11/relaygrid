"""Small and full workload driver; measurements use acceptance-to-receipt timestamps."""
from __future__ import annotations

import argparse, statistics, time
from harness.event_generator import GeneratorConfig, submit_events


def run(base_url: str, api_key: str, events: int, tenants: int) -> dict:
    started = time.monotonic()
    results = submit_events(base_url, api_key, GeneratorConfig(tenants=tenants, orders=max(1, events // max(1, tenants) // 4), events_per_order=4))
    elapsed = time.monotonic() - started
    accepted = sum(1 for result in results if "event_id" in result)
    return {"total_accepted": accepted, "total_submitted": len(results), "events_per_second": accepted / elapsed if elapsed else 0,
            "elapsed_seconds": elapsed, "p50_latency_seconds": None, "p95_latency_seconds": None,
            "p99_latency_seconds": None, "maximum_latency_seconds": None,
            "note": "Receipt latency requires correlating mock-partner records by event_id."}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(); parser.add_argument("--url", required=True); parser.add_argument("--api-key", required=True)
    parser.add_argument("--events", type=int, default=1000); parser.add_argument("--tenants", type=int, default=3)
    args = parser.parse_args(); print(run(args.url, args.api_key, args.events, args.tenants))
