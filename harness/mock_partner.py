"""Configurable FastAPI partner simulator; secrets are supplied at runtime."""
from __future__ import annotations

import asyncio
import json
import os
import time
from datetime import UTC, datetime
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from harness.partner_config import EndpointBehavior
from harness.request_recorder import RecordedRequest, RequestRecorder, now_iso

app = FastAPI(title="RelayGrid Mock Partner")
recorder = RequestRecorder()
behaviors: dict[str, EndpointBehavior] = {}
secrets: dict[str, dict[str, tuple[bytes, datetime | None]]] = {}


def _behavior(name: str) -> EndpointBehavior:
    return behaviors.setdefault(name, EndpointBehavior(name=name, seed=int(os.getenv("MOCK_SEED", "0"))))


def _verify(headers: dict[str, str], body: bytes, endpoint: str, signature_headers: list[str]) -> tuple[bool, list[str], dict]:
    from harness.signatures import verify_received_signatures
    try:
        payload = json.loads(body)
    except json.JSONDecodeError:
        return False, [], {}
    valid, ids = verify_received_signatures(
        method="POST", path_and_query=headers.get("x-relaygrid-path", f"/partner/{endpoint}/deliver").encode(),
        timestamp=headers.get("x-relaygrid-timestamp", ""), body=body,
        signature_headers=signature_headers,
        keys=secrets.get(endpoint, {}),
    )
    return valid, ids, payload


@app.post("/partner/{endpoint}/deliver")
async def deliver(endpoint: str, request: Request):
    behavior = _behavior(endpoint)
    body = await request.body()
    headers = {k.lower(): v for k, v in request.headers.items()}
    valid, key_ids, payload = _verify(
        headers, body, endpoint, request.headers.getlist("x-relaygrid-signature")
    )
    received = now_iso()
    metadata = RecordedRequest(endpoint, headers.get("x-relaygrid-delivery-id"),
        headers.get("x-relaygrid-event-id"), payload.get("tenant_id"), payload.get("partition_key"),
        payload.get("sequence_no"), payload.get("event_type"), body, headers, received, None, None,
        valid, key_ids)
    if not valid:
        metadata.response_status = 401
        metadata.completed_at = now_iso(); recorder.add(metadata)
        return JSONResponse({"error": "invalid signature"}, status_code=401)
    behavior.requests += 1
    if behavior.mode == "slow":
        await asyncio.sleep(behavior.delay_seconds or 10)
    if behavior.mode == "recovering" and not behavior.healthy_now():
        status = behavior.response_code
    elif behavior.mode == "flapping" and behavior.rng.random() < behavior.failure_probability:
        status = behavior.response_code
    elif behavior.mode == "rate_limited":
        status = 429
    elif behavior.mode == "always_failing":
        status = behavior.response_code
    else:
        status = 200
    metadata.response_status = status; metadata.completed_at = now_iso(); recorder.add(metadata)
    response_headers = {"Retry-After": str(behavior.retry_after_seconds)} if status == 429 else {}
    return JSONResponse({"accepted": status < 300}, status_code=status, headers=response_headers)


@app.get("/admin/requests")
def requests(tenant: str | None = None, endpoint: str | None = None, delivery_id: str | None = None,
             event_id: str | None = None, partition_key: str | None = None, sequence_no: int | None = None):
    filters = {k: v for k, v in {"tenant_id": tenant, "endpoint": endpoint, "delivery_id": delivery_id,
        "event_id": event_id, "partition_key": partition_key, "sequence_no": sequence_no}.items() if v is not None}
    return {"requests": [r.json() for r in recorder.query(**filters)], "unique_delivery_ids": len(recorder.unique_delivery_ids())}


@app.post("/admin/reset")
def reset():
    recorder.reset(); return {"reset": True}


@app.post("/admin/endpoints/{endpoint}")
async def configure(endpoint: str, request: Request):
    values = await request.json(); current = _behavior(endpoint)
    for key, value in values.items():
        if key == "seed":
            current.seed = int(value); import random; current.rng = random.Random(current.seed)
        elif hasattr(current, key): setattr(current, key, value)
    if "keys" in values:
        secrets[endpoint] = {k: (v.encode(), None) for k, v in values["keys"].items()}
    if "keys_b64" in values:
        import base64
        secrets[endpoint] = {k: (base64.b64decode(v), None) for k, v in values["keys_b64"].items()}
    return {"endpoint": endpoint, "behavior": current.__dict__ | {"rng": None}}


@app.get("/health")
def health(): return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn
    kwargs = {}
    if (os.getenv("MOCK_PARTNER_TLS_CERT") and os.getenv("MOCK_PARTNER_TLS_KEY")
            and os.path.exists(os.environ["MOCK_PARTNER_TLS_CERT"])
            and os.path.exists(os.environ["MOCK_PARTNER_TLS_KEY"])):
        kwargs.update(ssl_certfile=os.environ["MOCK_PARTNER_TLS_CERT"], ssl_keyfile=os.environ["MOCK_PARTNER_TLS_KEY"])
    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("PORT", "9000")), **kwargs)
