# Component 4: HTTP Delivery and HMAC Signing

## Scope and interface

`HttpDeliveryExecutor` accepts a `DeliveryClaim` from Component 2 or Component
3 and performs one outbound attempt. It returns an `ExecutionOutcome` for
Component 5. It does not acquire claims or change `Delivery.status`.

Create one executor per worker process and reuse its `httpx.AsyncClient` pool.
Use it as an async context manager or call `aclose()` on shutdown. The caller
passes the outcome to Component 5 and calls `WorkerLifecycle.finished(claim)`
after Component 5 has durably recorded the resulting delivery transition. The
optional lifecycle argument lets the executor mark the claim started before
attempt persistence and network I/O; the executor does not finish the lifecycle
claim itself.

The executor does not implement retry delay, rate limiting, circuit breakers,
DLQ transitions, or replay. Those decisions remain with Component 5.

## Request contract

Every request is `POST` with `Content-Type: application/json`. The deterministic
JSON envelope contains:

```json
{
  "delivery_id": "<stable delivery UUID>",
  "event_id": "<stable event UUID>",
  "event_type": "ORDER_PAID",
  "occurred_at": "2026-12-04T09:30:00Z",
  "partition_key": "order-42",
  "sequence_no": 2,
  "tenant_id": "<tenant UUID>",
  "payload": {"amount": 1500}
}
```

The exact field names above form the partner envelope. Serialization uses UTF-8,
sorted object keys, compact separators, preserved Unicode, and rejects NaN or
infinite numbers. The exact resulting body bytes are signed and sent without
re-serialization. The delivery ID is read from the existing delivery row and
never regenerated during retries.

Required headers:

- `Content-Type: application/json`
- `X-RelayGrid-Event-Id`
- `X-RelayGrid-Delivery-Id`
- `X-RelayGrid-Event-Type`
- `X-RelayGrid-Timestamp`
- One repeated `X-RelayGrid-Signature` header per valid signing key.

The signature header value is:

```text
v1;key_id=<percent-encoded-key-id>;algorithm=hmac-sha256;signature=<lowercase-hex>
```

The request timestamp is UTC RFC3339 with six fractional digits, for example
`2026-12-04T09:30:00.123456Z`. The same timestamp is used for all signatures on
one request.

## Canonical signing input

The v1 signing input is the UTF-8 timestamp, uppercase method, exact
percent-encoded path and query bytes from the HTTPX request URL, and exact body
bytes. Newline bytes separate timestamp, method, path/query, and body:

```text
timestamp + "\n" + method.upper() + "\n" + raw_path_and_query + "\n" + body
```

There is no trailing newline after the body. The digest is HMAC-SHA256 over
these bytes, encoded as lowercase hexadecimal. The hostname and headers are not
part of the canonical input. Redirects are disabled, so the signed path is the
path actually sent.

An independent partner verifier can use this example (the secret is
non-production):

```python
import hashlib
import hmac

secret = b"relaygrid-test-secret"
timestamp = "2026-12-04T09:30:00.123456Z"
method = "POST"
path_and_query = b"/webhooks/events?version=1"
body = b'{"message":"hello"}'
canonical = timestamp.encode("ascii") + b"\n" + method.encode("ascii")
canonical += b"\n" + path_and_query + b"\n" + body
signature_hex = hmac.new(secret, canonical, hashlib.sha256).hexdigest()
```

The tests independently calculate the digest with `hmac` and use
`hmac.compare_digest` through the reference verifier. Changing timestamp,
method, path/query, or body changes the signature.

## Signing-key encryption and rotation

The executor reads `endpoint_signing_keys` using PostgreSQL time and requires
`is_active`, `valid_from <= clock_timestamp()`, and an unset or future
`valid_until`. It signs with every currently valid key. Zero valid keys is a
signing configuration failure and no HTTP request is sent. More than two valid
keys is also treated as configuration failure; rotation is defined for at most
two simultaneously valid keys.

The current repository had no ciphertext format or decryption implementation.
Component 4 defines AES-256-GCM storage bytes as:

```text
ASCII "RGK1" || 12-byte nonce || AES-GCM ciphertext and 16-byte tag
```

Associated data is the UTF-8 string
`relaygrid:endpoint-signing-key:v1:<endpoint UUID>:<key ID>`. The 32-byte AES
key is supplied as base64 in `ENDPOINT_SIGNING_ENCRYPTION_KEY_B64`; it is not
stored with the ciphertext. Invalid version, authentication tag, missing
configuration, empty plaintext, or bad key length fails closed. No key
provisioning API is included; external configuration/key provisioning must
produce this format. Plaintext signing secrets never enter logs or persistent
rows.

## Endpoint URL and SSRF policy

The shared endpoint model stores an unrestricted URL and the existing code had
no outbound URL validation. Component 4 requires HTTPS, rejects URL credentials
and fragments, and permits ports 443 and 8443 by default. DNS is resolved on
each request; every result must be globally routable. Loopback, private,
link-local, multicast, reserved, and unspecified addresses are rejected. The
validated IP results are pinned into the HTTP transport for the connection,
while TLS SNI and certificate validation use the original hostname. This closes
the validation-to-connect DNS rebinding gap. Redirects and environment proxies
are disabled; TLS verification is never disabled. HTTP and local/private
partner URLs therefore require a deliberately different reviewed policy before
they can be used.

The constructor accepts an injected HTTPX client and URL resolver for tests.
Production workers should use the executor's default pinned transport and
resolver; a custom client transport can bypass the network pinning guarantee.

## HTTP behavior and classifications

The executor reuses a pooled HTTP/1.1 client. Defaults are connect 5 seconds,
read 10 seconds, write 10 seconds, pool 5 seconds, and 20 seconds total. It
renews the lease every 8 seconds by default while a request is in flight. The
renewal interval must be shorter than the Component 2 lease duration. A lost
claim or renewal error cancels the in-flight request where possible; an already
accepted partner request cannot be retracted, so delivery remains at-least-once.

All 2xx responses are success. Redirects are not followed and are failures.
4xx, 429, and 5xx have distinct outcome categories. For 429, the raw
`Retry-After` value (bounded to 256 characters) is returned to Component 5;
Component 4 does not parse or schedule it. Connect, read, write, pool, overall,
TLS, connection, and other network failures have separate categories.

Response excerpts are limited to 4096 bytes by default, decoded with replacement
for invalid UTF-8, and redacted for bearer tokens, common secret fields, and
known signing secret values. Payloads, signatures, and raw exception text are
not logged. The executor records whether excerpt truncation occurred.

## Attempt persistence and ownership

Before executing, the executor calls `LeaseManager.require_owned` in a short
transaction and loads the delivery, event, endpoint, and valid keys. It commits
before DNS resolution or network activity. It then allocates
`attempt_number = deliveries.attempt_count + 1` while `require_owned` holds the
delivery row lock, increments `attempt_count`, inserts a `delivery_attempts`
row, and commits before sending HTTP. The unique
`(delivery_id, attempt_number)` constraint is an additional guard. Preflight
failures such as missing keys or rejected URLs are persisted as completed
execution attempts with no HTTP status so Component 5 can handle them.

After the response or transport failure, another short transaction calls
`require_owned`, completes the attempt row, and updates the delivery's
`last_http_status`, `last_error`, and `updated_at`. It does not change the
delivery status, retry time, or lease. If ownership is stale, that worker
cannot complete the attempt or update the delivery result. A started attempt
may remain incomplete after a worker crash or ownership loss; recovery can then
retry the stable delivery ID. The partner must deduplicate that ID because the
system is at-least-once, not exactly-once.

If the response is received but attempt-result persistence fails, the returned
outcome reports `attempt_persistence_failure`; the delivery remains unresolved
for lease recovery or Component 5 handling. No database transaction remains
open during HTTP I/O.

## Component 5 outcome

`ExecutionOutcome` includes the original claim context, attempt number, start
and finish times, duration, category, HTTP status, raw `Retry-After`, bounded
excerpt, truncation flag, and a sanitized error category. Component 5 uses this
information to mark success or choose retry, breaker, and DLQ actions. The
executor never marks a delivery delivered or retryable itself.

The repository has no Prometheus client or established metrics registry. An
optional low-cardinality metrics protocol reports category, HTTP status,
duration, and truncation. Structured logs include delivery, tenant, endpoint,
attempt, category, status, and duration, but not request payload, signing
material, response headers other than `Retry-After` in the returned outcome, or
full endpoint URL.

## Validation

Run the focused Docker tests with:

```sh
docker compose run --rm --no-deps app python -m pytest -q \
  tests/unit/delivery/test_executor_signing.py \
  tests/integration/delivery/test_http_executor_postgres.py
```

Unit coverage verifies exact canonical signing behavior, Unicode and nested JSON,
AES-GCM context binding, URL and address rejection, and exception mapping.
PostgreSQL integration coverage verifies transmitted body/signature bytes,
dual-key rotation, expired/inactive key exclusion, stable delivery IDs across
attempts, attempt persistence, timeout and response classification, bounded
redaction, lease renewal, stale-owner rejection, no transaction during HTTP,
and parallel execution for distinct ordering identities. The tests use HTTPX
mock transports and do not contact partner services.

## Limitations

- No shared schema migration was needed. Existing attempt count and uniqueness
  fields allocate attempts under the live delivery row lock.
- Component 5 is not implemented yet; callers must durably apply the returned
  outcome before calling `WorkerLifecycle.finished`.
- The encryption key format and environment variable are new runtime contracts;
  external key provisioning must adopt them before stored signing-key rows can
  be consumed.
- The executor has no live partner benchmark because the repository does not
  contain a worker service or mock partner server. Test timings are functional
  checks, not production latency measurements.
