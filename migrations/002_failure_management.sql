-- Component 5 durable endpoint coordination, DLQ replay, and operator resolution.
BEGIN;

ALTER TABLE deliveries
    ADD COLUMN IF NOT EXISTS dlq_entered_at timestamptz,
    ADD COLUMN IF NOT EXISTS operator_resolved_at timestamptz;

CREATE TABLE IF NOT EXISTS endpoint_rate_limit_state (
    endpoint_id uuid PRIMARY KEY REFERENCES endpoints(id) ON DELETE CASCADE,
    tokens double precision NOT NULL CHECK (tokens >= 0),
    refilled_at timestamptz NOT NULL,
    cooldown_until timestamptz
);

CREATE TABLE IF NOT EXISTS endpoint_circuit_breakers (
    endpoint_id uuid PRIMARY KEY REFERENCES endpoints(id) ON DELETE CASCADE,
    state varchar(16) NOT NULL DEFAULT 'CLOSED' CHECK (state IN ('CLOSED', 'OPEN', 'HALF_OPEN')),
    opened_until timestamptz,
    probe_delivery_id uuid REFERENCES deliveries(id) ON DELETE RESTRICT,
    probe_owner_key varchar(255),
    transitioned_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((probe_delivery_id IS NULL) = (probe_owner_key IS NULL))
);

CREATE TABLE IF NOT EXISTS endpoint_circuit_failures (
    id uuid PRIMARY KEY,
    endpoint_id uuid NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    occurred_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS ix_endpoint_circuit_failures_window
    ON endpoint_circuit_failures (endpoint_id, occurred_at);

CREATE TABLE IF NOT EXISTS delivery_resolution_audit (
    id uuid PRIMARY KEY,
    delivery_id uuid NOT NULL REFERENCES deliveries(id) ON DELETE RESTRICT,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    endpoint_id uuid NOT NULL REFERENCES endpoints(id) ON DELETE RESTRICT,
    partition_key varchar(255) NOT NULL,
    operator_id varchar(255) NOT NULL,
    reason text NOT NULL CHECK (length(btrim(reason)) > 0),
    resolved_at timestamptz NOT NULL,
    CONSTRAINT uq_delivery_resolution_audit_delivery UNIQUE (delivery_id)
);

COMMIT;
