"""RelayGrid authenticated ingestion API with direct Kafka acceptance."""
from __future__ import annotations

import os
import re
import urllib.request
import time
from time import perf_counter
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.staticfiles import StaticFiles
from fastapi.responses import Response, FileResponse, JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Histogram, generate_latest
from sqlalchemy.orm import Session
from sqlalchemy import func, select

from app.auth.dependencies import get_current_tenant
from app.auth.schemas import TenantContext
from app.core.database import dispose_engine, get_db, record_transaction_duration
from app.schemas.shared import ProducerEventRequest
from app.services.event_ingestion import EventConflict, ingest_event
from app.services.direct_kafka_ingestion import EventPublicationUnavailable, publish_event
from app.models.shared import Event, Tenant, Endpoint, Delivery
from app.core.database import get_session_factory


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    dispose_engine()


app = FastAPI(title="Relaygrid Ingestion API", lifespan=lifespan)
app.mount("/dashboard/static", StaticFiles(directory="dashboard"), name="dashboard-static")
api_request_duration = Histogram("relaygrid_api_request_duration_seconds", "API request duration", ["method", "path", "status"])
INGESTED_EVENTS = Counter("relaygrid_ingested_events_total", "Accepted events by tenant", ("tenant",))
INGESTION_LATENCY = Histogram("relaygrid_ingestion_latency_seconds", "Accept latency by tenant", ("tenant",))


@app.get("/dashboard", include_in_schema=False)
def dashboard() -> FileResponse:
    return FileResponse("dashboard/index.html")


@app.get("/dashboard/data", include_in_schema=False)
def dashboard_data() -> JSONResponse:
    """Small same-origin adapter for the worker Prometheus endpoint."""
    raws = []
    for worker_url in ("http://delivery-worker:8001/metrics", "http://relaygrid-delivery-worker-2:8001/metrics"):
        try:
            raws.append(urllib.request.urlopen(worker_url, timeout=2).read().decode())
        except Exception:
            pass
    if not raws:
        return JSONResponse({"status": "worker-unavailable", "tenants": {}})
    raw = "\n".join(raws)
    app_raw = generate_latest().decode()
    selected = {}
    outcomes = {}
    endpoints = {}
    ingested = {}
    def p95(text: str, metric: str, tenant: str) -> float:
        rows=[]
        pattern = re.compile(metric + r'_bucket\{([^}]*)\} ([0-9.]+)')
        for line in text.splitlines():
            m=pattern.match(line)
            if m:
                labels=m.group(1)
                tm=re.search(r'tenant="([^"]+)"', labels)
                lm=re.search(r'le="([^"]+)"', labels)
                if tm and lm and tm.group(1) == tenant:
                    rows.append((float(lm.group(1)) if lm.group(1) != '+Inf' else float('inf'), float(m.group(2))))
        if not rows: return 0.0
        target=rows[-1][1]*.95
        return next(bucket for bucket,count in rows if count >= target)
    for line in raw.splitlines():
        m = re.match(r'relaygrid_worker_tenant_selected_total\{([^}]*)\} ([0-9.]+)', line)
        if m:
            tm=re.search(r'tenant="([^"]+)"', m.group(1))
            if tm: selected[tm.group(1)] = selected.get(tm.group(1), 0) + float(m.group(2))
        m = re.match(r'relaygrid_worker_tenant_deliveries_total\{([^}]*)\} ([0-9.]+)', line)
        if m:
            tm=re.search(r'tenant="([^"]+)"', m.group(1)); om=re.search(r'outcome="([^"]+)"', m.group(1))
            if tm and om: outcomes.setdefault(tm.group(1), {})[om.group(1)] = outcomes.setdefault(tm.group(1), {}).get(om.group(1), 0) + float(m.group(2))
        m = re.match(r'relaygrid_worker_tenant_endpoint_deliveries_total\{([^}]*)\} ([0-9.]+)', line)
        if m:
            tm=re.search(r'tenant="([^"]+)"', m.group(1)); em=re.search(r'endpoint="([^"]+)"', m.group(1)); om=re.search(r'outcome="([^"]+)"', m.group(1))
            if tm and em and om: endpoints.setdefault(tm.group(1), {}).setdefault(em.group(1), {})[om.group(1)] = endpoints.setdefault(tm.group(1), {}).setdefault(em.group(1), {}).get(om.group(1), 0) + float(m.group(2))
    for line in app_raw.splitlines():
        m = re.match(r'relaygrid_ingested_events_total\{tenant="([^"]+)"\} ([0-9.]+)', line)
        if m: ingested[m.group(1)] = float(m.group(2))
    # Prometheus counters are process-local; use the rebuildable accepted-event
    # projection so a dashboard restart does not display zero after real traffic.
    try:
        with get_session_factory()() as session:
            totals = session.execute(select(Event.tenant_id, func.count(Event.id)).group_by(Event.tenant_id)).all()
            tenant_rows = session.execute(select(Tenant.id, Tenant.name)).all()
            tenant_names = {str(tenant_id): name for tenant_id, name in tenant_rows}
            for tenant_id, total in totals:
                ingested[str(tenant_id)] = max(ingested.get(str(tenant_id), 0), float(total))
    except Exception:
        tenant_names = {}
    names = set(selected) | set(outcomes) | set(ingested)
    tenants = {t: {"name": tenant_names.get(t, t), "selected": selected.get(t, 0), "ingested": ingested.get(t, 0),
                   "ingestion_p95_ms": p95(app_raw, 'relaygrid_ingestion_latency_seconds', t)*1000,
                   "delivery_p95_ms": p95(raw, 'relaygrid_worker_tenant_delivery_seconds', t)*1000,
                   "outcomes": outcomes.get(t, {}), "endpoints": endpoints.get(t, {})} for t in names}
    return JSONResponse({"status": "ok", "tenants": tenants, "worker_metrics_at": perf_counter()})

@app.get("/dashboard/orders", include_in_schema=False)
def dashboard_orders(limit: int = 40) -> JSONResponse:
    try:
        with get_session_factory()() as session:
            rows = session.execute(select(Event, Tenant.name).join(Tenant, Tenant.id == Event.tenant_id).order_by(Event.occurred_at.desc()).limit(max(1, min(limit, 200)) * 4)).all()
            endpoint_names = {str(e.id): e.name for e in session.scalars(select(Endpoint)).all()}
            deliveries_by_event = {str(event.id): session.scalars(select(Delivery).where(Delivery.event_id == event.id)).all() for event, _ in rows}
    except Exception as exc:
        return JSONResponse({"status": "error", "error": str(exc), "orders": []}, status_code=503)
    states = {}
    try:
        from kafka import KafkaConsumer
        from app.delivery.kafka_authority.contracts import TOPICS, stable_delivery_id
        consumer = KafkaConsumer(TOPICS["state"], TOPICS["results"], TOPICS["dlq"], bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"), group_id=f"dashboard-orders-{uuid.uuid4().hex}", auto_offset_reset="earliest", enable_auto_commit=False, max_poll_records=1000)
        deadline=time.monotonic()+15
        while time.monotonic() < deadline:
            batches=consumer.poll(1000)
            if not batches: break
            for records in batches.values():
                for record in records:
                    value=json.loads(record.value); did=value.get("delivery_id")
                    if did: states[did]=value.get("to_state") or value.get("outcome") or "OBSERVED"
        consumer.close()
    except Exception: pass
    orders={}
    from app.delivery.kafka_authority.contracts import stable_delivery_id
    for event, tenant_name in rows:
        key=(str(event.tenant_id), event.partition_key); item=orders.setdefault(key,{"tenant":tenant_name,"tenant_id":str(event.tenant_id),"order_id":event.partition_key,"events":[]})
        stages=[]
        for delivery in deliveries_by_event[str(event.id)]:
            did=str(stable_delivery_id(event.id, delivery.endpoint_id)); stages.append({"endpoint":endpoint_names.get(str(delivery.endpoint_id),str(delivery.endpoint_id)),"delivery_id":did,"state":states.get(did,"ACCEPTED")})
        item["events"].append({"event_id":str(event.id),"event_type":event.event_type,"sequence":event.sequence_no,"stages":stages})
    result=[]
    for item in orders.values():
        item["events"].sort(key=lambda e:e["sequence"]); expected=1
        for event in item["events"]:
            event["out_of_order"]=event["sequence"]!=expected; event["flow_state"]="PENDING / OUT OF ORDER" if event["out_of_order"] else "IN ORDER"
            if not event["out_of_order"]: expected+=1
        result.append(item)
    # Put multi-stage orders first so the dashboard immediately demonstrates
    # the lifecycle view instead of being filled by one-event Tenant B samples.
    result.sort(key=lambda item: (-len(item["events"]), item["order_id"]))
    return JSONResponse({"status":"ok","orders":result[:max(1,min(limit,200))]})


@app.middleware("http")
async def measure_request(request, call_next):
    started = perf_counter()
    response = await call_next(request)
    api_request_duration.labels(request.method, request.url.path, str(response.status_code)).observe(perf_counter() - started)
    return response


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/v1/producer/tenant")
def authenticated_tenant(
    tenant: Annotated[TenantContext, Depends(get_current_tenant)],
) -> dict[str, str]:
    """Small protected surface demonstrating the trusted tenant dependency."""
    return {"tenant_id": str(tenant.tenant_id), "tenant_name": tenant.tenant_name}


@app.post("/v1/events", status_code=202)
def accept_event(
    event: ProducerEventRequest,
    tenant: Annotated[TenantContext, Depends(get_current_tenant)],
    db: Annotated[Session, Depends(get_db)],
    idempotency_key: Annotated[str | None, Header(alias="Idempotency-Key")] = None,
) -> dict[str, object]:
    started = perf_counter()
    try:
        if idempotency_key is not None and not 1 <= len(idempotency_key) <= 255:
            raise HTTPException(status_code=400, detail="Idempotency-Key must be 1-255 characters")
        result = ingest_event(db, tenant, event, idempotency_key=idempotency_key)
    except EventConflict as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from None
    try:
        # Kafka is the acceptance boundary. The SQL transaction is only a
        # rebuildable compatibility projection and is committed after Kafka
        # has acknowledged the canonical event envelope.
        if not result.duplicate:
            publish_event(result.event)
        db.commit()
    except EventPublicationUnavailable:
        db.rollback()
        raise HTTPException(status_code=503, detail="Event acceptance temporarily unavailable") from None
    except Exception:
        db.rollback()
        raise HTTPException(
            status_code=503,
            detail="Event acceptance temporarily unavailable",
        ) from None
    finally:
        if 'result' in locals():
            tenant_label = str(tenant.tenant_id)
            INGESTED_EVENTS.labels(tenant_label).inc()
            INGESTION_LATENCY.labels(tenant_label).observe(perf_counter() - started)
        record_transaction_duration(perf_counter() - started)
    return {
        "event_id": str(result.event.id),
        "status": "accepted",
        "duplicate": result.duplicate,
        "delivery_ids": [str(delivery.id) for delivery in result.deliveries],
    }


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.getenv("APP_PORT", "8000")))
