"""Kafka-native delivery worker used by the existing worker entry point.

Kafka owns intent consumption and state/result records. Endpoint configuration is
read only from the local ConfigurationCache; SQL is never touched here.
"""
from __future__ import annotations
import hashlib, hmac, json, logging, os, threading, time
from datetime import UTC, datetime
from uuid import UUID

import httpx
from urllib.parse import urlsplit
from .config_cache import ConfigurationCache
from .contracts import TOPICS, canonical_json, kafka_key
from .retry import next_attempt_at
from .state_bootstrap import bootstrap_state
from .recovery import StateReconstruction
from .controls import EndpointControls
from .coordinator import KafkaWorkCoordinator
from app.delivery.executor.signing import canonical_signing_input, serialize_delivery_envelope, sign_request, signature_header_value
from app.delivery.worker.metrics import TENANT_SELECTED, TENANT_DELIVERIES, TENANT_DELIVERY_SECONDS, TENANT_ENDPOINT_DELIVERIES

logger = logging.getLogger(__name__)

class KafkaNativeWorker:
    def __init__(self, cache: ConfigurationCache, *, bootstrap: str, group_id: str, max_in_flight: int = 16):
        self.cache, self.bootstrap, self.group_id, self.max_in_flight = cache, bootstrap, group_id, max_in_flight
        self.stop_event = threading.Event(); self.thread = None; self._states = {}; self._lock = threading.RLock()
        self.ready = False; self.recovered = StateReconstruction()
        self.controls = EndpointControls()
        weights = json.loads(os.getenv("RELAYGRID_TENANT_WEIGHTS_JSON", "{}"))
        self.coordinator = KafkaWorkCoordinator({str(k): int(v) for k, v in weights.items()})
        self._client = httpx.Client(timeout=float(os.getenv("WORKER_HTTP_TIMEOUT_SECONDS", "20")), verify=os.getenv("WORKER_PARTNER_CA_FILE") or True)

    def start(self):
        self.recovered = bootstrap_state(self.bootstrap, group_id=f"{self.group_id}-recovery")
        self._states = {str(did): delivery.state.value for did, delivery in self.recovered.deliveries.items()}
        self._restore_scheduler()
        self.thread = threading.Thread(target=self.run, name="kafka-delivery-worker", daemon=True); self.thread.start()
        self.ready = True
        logger.info("Kafka native delivery worker started", extra={"group_id": self.group_id})

    def _restore_scheduler(self):
        from kafka import KafkaConsumer
        c = KafkaConsumer(TOPICS["checkpoints"], bootstrap_servers=self.bootstrap,
                          group_id=f"{self.group_id}-scheduler-recovery", auto_offset_reset="earliest", consumer_timeout_ms=1000)
        try:
            for record in c:
                try: self.coordinator.restore(json.loads(record.value))
                except (TypeError, ValueError): logger.warning("invalid scheduler checkpoint", extra={"offset": record.offset})
        finally: c.close()
    def stop(self):
        self.stop_event.set()
        if self.thread: self.thread.join(timeout=10)
        self._client.close()

    def run(self):
        from kafka import KafkaConsumer, KafkaProducer
        consumer = KafkaConsumer(TOPICS["intents"], bootstrap_servers=self.bootstrap, group_id=self.group_id,
            enable_auto_commit=False, auto_offset_reset="earliest", max_poll_records=self.max_in_flight)
        producer = KafkaProducer(bootstrap_servers=self.bootstrap, acks="all", retries=10, max_in_flight_requests_per_connection=1)
        logger.info("Kafka native delivery consumer connected", extra={"topic": TOPICS["intents"]})
        try:
            next_commit = {}
            completed_offsets = {}
            pending_records = {}
            while not self.stop_event.is_set():
                from kafka.structs import TopicPartition, OffsetAndMetadata
                for partition, records in consumer.poll(1000).items():
                    for record in records:
                        try:
                            intent = json.loads(record.value)
                            self.coordinator.add(intent)
                            pending_records[UUID(intent["delivery_id"])] = (partition, record.offset)
                            next_commit.setdefault(partition, record.offset)
                        except Exception:
                            logger.exception("Kafka delivery failed; input offset remains uncommitted")
                            raise
                while pending_records and not self.stop_event.is_set():
                    selected = self.coordinator.choose()
                    if selected is None: break
                    tenant_label = str(selected.intent.get("tenant_id", "unknown"))
                    TENANT_SELECTED.labels(tenant_label).inc()
                    try:
                        terminal = self._process(selected.intent, producer)
                    except Exception as exc:
                        logger.exception("delivery execution failed; scheduling durable retry")
                        self._schedule_transient_retry(selected.intent, producer, str(exc))
                        terminal = False
                    if terminal:
                        self.coordinator.completed(selected.delivery_id)
                    else:
                        self.coordinator.deferred(selected.delivery_id)
                    partition, offset = pending_records.pop(selected.delivery_id)
                    completed_offsets.setdefault(partition, set()).add(offset)
                    commit_to = next_commit[partition]
                    while commit_to in completed_offsets[partition]:
                        completed_offsets[partition].remove(commit_to)
                        commit_to += 1
                    if commit_to != next_commit[partition]:
                        next_commit[partition] = commit_to
                    # kafka-python 2.3 requires the leader epoch in the explicit
                    # offset object.  -1 preserves the broker-managed epoch
                    # semantics while keeping the commit transactional with
                    # the contiguous completion ledger above.
                    consumer.commit(offsets={TopicPartition(partition.topic, partition.partition): OffsetAndMetadata(commit_to, None, -1)})
                    producer.send(TOPICS["checkpoints"], key=self.group_id.encode(), value=canonical_json(self.coordinator.checkpoint())).get(timeout=30)
        except Exception:
            logger.exception("Kafka native delivery consumer exited")
            raise
        finally: consumer.close(); producer.close()

    def _process(self, intent: dict, producer) -> None:
        did = UUID(intent["delivery_id"]); key = intent["ordering_key"]
        with self._lock:
            if self._states.get(str(did)) in ("DELIVERED", "DLQ"): return
            self._states[str(did)] = "PROCESSING"
        self._state(producer, intent, "PENDING", "PROCESSING", 1)
        config = next((x for x in self.cache.matching(UUID(intent["tenant_id"]), intent.get("event_type", "")) if str(x.endpoint_id) == intent["endpoint_id"]), None)
        if config is None: raise RuntimeError(f"configuration unavailable for endpoint {intent['endpoint_id']}")
        now = datetime.now(UTC)
        if not self.controls.admit(str(config.endpoint_id), rate=config.rate_limit_per_second, burst=config.rate_limit_burst, now=now):
            raise RuntimeError("endpoint control deferred delivery")
        attempt = int(intent.get("attempt", 1)); body = canonical_json(intent["payload"]); timestamp = datetime.now(UTC).isoformat()
        headers = {"content-type": "application/json", "x-relaygrid-delivery-id": str(did), "x-relaygrid-event-id": intent["event_id"], "x-relaygrid-timestamp": timestamp}
        secrets = {key: value.encode() for key, value in json.loads(os.getenv("RELAYGRID_SIGNING_SECRETS_JSON", "{}")).items()}
        secret_file = os.getenv("RELAYGRID_SIGNING_SECRETS_FILE")
        if secret_file:
            try:
                source = json.load(open(secret_file, encoding="utf-8"))
                for item in source.get("tenants", {}).values():
                    if item.get("key_id") and item.get("secret_b64"):
                        import base64
                        secrets[item["key_id"]] = base64.b64decode(item["secret_b64"])
            except (OSError, ValueError, KeyError):
                logger.exception("secure signing secret file could not be loaded")
        parsed = urlsplit(config.url); path = (parsed.path or "/") + (("?" + parsed.query) if parsed.query else "")
        endpoint_name = parsed.path.strip("/").split("/")[1] if len(parsed.path.strip("/").split("/")) > 1 else str(config.endpoint_id)
        signing_input = canonical_signing_input(timestamp=timestamp, method="POST", path_and_query=path.encode(), body=body)
        for ref in config.signing_key_refs:
            secret = secrets.get(ref); 
            if secret: headers.setdefault("x-relaygrid-signature", []).append(signature_header_value(ref, sign_request(secret, signing_input)))
        if isinstance(headers.get("x-relaygrid-signature"), list): headers["x-relaygrid-signature"] = ", ".join(headers["x-relaygrid-signature"])
        started = time.monotonic(); response = self._client.post(config.url, content=body, headers=headers); elapsed = int((time.monotonic()-started)*1000)
        status = response.status_code; result = {"schema_version": 2, "delivery_id": str(did), "event_id": intent["event_id"], "endpoint_id": intent["endpoint_id"], "attempt": attempt, "http_status": status, "response_ms": elapsed, "occurred_at": datetime.now(UTC).isoformat(), "correlation_id": intent.get("correlation_id", str(did))}
        TENANT_DELIVERY_SECONDS.labels(str(intent["tenant_id"])).observe(elapsed / 1000)
        if 200 <= status < 300:
            self.controls.record(str(config.endpoint_id), True, datetime.now(UTC))
            result["outcome"] = "DELIVERED"; TENANT_DELIVERIES.labels(str(intent["tenant_id"]), "delivered").inc(); TENANT_ENDPOINT_DELIVERIES.labels(str(intent["tenant_id"]), endpoint_name, "delivered").inc(); self._states[str(did)] = "DELIVERED"; self._state(producer, intent, "PROCESSING", "DELIVERED", attempt); producer.send(TOPICS["results"], key=str(did).encode(), value=canonical_json(result)).get(timeout=30); return True
        maximum = int(config.max_attempts)
        self.controls.record(str(config.endpoint_id), False, datetime.now(UTC))
        if attempt >= maximum:
            result["outcome"] = "DLQ"; TENANT_DELIVERIES.labels(str(intent["tenant_id"]), "dlq").inc(); TENANT_ENDPOINT_DELIVERIES.labels(str(intent["tenant_id"]), endpoint_name, "dlq").inc(); self._states[str(did)] = "DLQ"; self._state(producer, intent, "PROCESSING", "DLQ", attempt, reason=f"HTTP {status}"); producer.send(TOPICS["dlq"], key=kafka_key(UUID(intent["tenant_id"]), intent["partition_key"], UUID(intent["endpoint_id"])), value=canonical_json(result)).get(timeout=30); return True
        retry_after = response.headers.get("retry-after") if status == 429 else None
        result["outcome"] = "RETRY_WAIT"; result["retry_after_seconds"] = float(retry_after) if retry_after and retry_after.isdigit() else None
        due = next_attempt_at(datetime.now(UTC), attempt, retry_after_seconds=result["retry_after_seconds"]); result["next_attempt_at"] = due.isoformat(); self._states[str(did)] = "RETRY_WAIT"; self._state(producer, intent, "PROCESSING", "RETRY_WAIT", attempt, next_attempt_at=due)
        producer.send(TOPICS["retries"], key=key.encode(), value=canonical_json({**intent, "attempt": attempt + 1, "next_attempt_at": due.isoformat(), "last_result": result})).get(timeout=30)
        return False

    def _state(self, producer, intent, previous, target, attempt, *, next_attempt_at=None, reason=None):
        value = {"schema_version": 2, "delivery_id": intent["delivery_id"], "event_id": intent["event_id"], "tenant_id": intent["tenant_id"], "from_state": previous, "to_state": target, "attempt": attempt, "at": datetime.now(UTC).isoformat(), "next_attempt_at": next_attempt_at.isoformat() if next_attempt_at else None, "reason": reason}
        producer.send(TOPICS["state"], key=intent["delivery_id"].encode(), value=canonical_json(value)).get(timeout=30)

    def _schedule_transient_retry(self, intent: dict, producer, reason: str) -> None:
        from datetime import timedelta
        due = datetime.now(UTC).replace(microsecond=0) + timedelta(seconds=1)
        attempt = int(intent.get("attempt", 1))
        self._states[str(intent["delivery_id"])] = "RETRY_WAIT"
        self._state(producer, intent, "PROCESSING", "RETRY_WAIT", attempt,
                    next_attempt_at=due, reason=reason[:500])
        producer.send(
            TOPICS["retries"], key=intent["ordering_key"].encode(),
            value=canonical_json({**intent, "next_attempt_at": due.isoformat(), "last_error": reason[:500]}),
        ).get(timeout=30)
