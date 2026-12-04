-- Frozen P4 shared foundation schema. Safe to rerun after partial application.
BEGIN;

DO $$
BEGIN
    CREATE TYPE delivery_status AS ENUM ('PENDING', 'PROCESSING', 'RETRY_WAIT', 'DELIVERED', 'DLQ');
EXCEPTION
    WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS tenants (
    id uuid PRIMARY KEY,
    name varchar(255) NOT NULL,
    api_key_hash varchar(255) NOT NULL UNIQUE,
    base_weight integer NOT NULL DEFAULT 1 CHECK (base_weight > 0),
    is_active boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS events (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    producer_event_id varchar(255) NOT NULL,
    partition_key varchar(255) NOT NULL,
    sequence_no integer NOT NULL CHECK (sequence_no > 0),
    event_type varchar(255) NOT NULL,
    payload jsonb NOT NULL,
    occurred_at timestamptz NOT NULL,
    accepted_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uq_events_tenant_producer_event UNIQUE (tenant_id, producer_event_id),
    CONSTRAINT uq_events_tenant_partition_sequence UNIQUE (tenant_id, partition_key, sequence_no)
);
CREATE INDEX IF NOT EXISTS ix_events_tenant_partition_sequence ON events (tenant_id, partition_key, sequence_no);

CREATE TABLE IF NOT EXISTS endpoints (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    name varchar(255) NOT NULL,
    url text NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    rate_limit_per_second integer NOT NULL DEFAULT 10 CHECK (rate_limit_per_second > 0),
    rate_limit_burst integer NOT NULL DEFAULT 10 CHECK (rate_limit_burst > 0),
    max_attempts integer NOT NULL DEFAULT 8 CHECK (max_attempts > 0),
    retry_base_ms integer NOT NULL DEFAULT 1000 CHECK (retry_base_ms > 0),
    retry_max_ms integer NOT NULL DEFAULT 300000 CHECK (retry_max_ms >= retry_base_ms),
    circuit_failure_threshold integer NOT NULL DEFAULT 5 CHECK (circuit_failure_threshold > 0),
    circuit_window_seconds integer NOT NULL DEFAULT 60 CHECK (circuit_window_seconds > 0),
    circuit_open_seconds integer NOT NULL DEFAULT 30 CHECK (circuit_open_seconds > 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uq_endpoints_tenant_name UNIQUE (tenant_id, name),
    CONSTRAINT uq_endpoints_id_tenant UNIQUE (id, tenant_id)
);
CREATE TABLE IF NOT EXISTS subscriptions (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    endpoint_id uuid NOT NULL,
    event_type varchar(255) NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    CONSTRAINT fk_subscriptions_endpoint_tenant FOREIGN KEY (endpoint_id, tenant_id) REFERENCES endpoints(id, tenant_id) ON DELETE RESTRICT,
    CONSTRAINT uq_subscriptions_endpoint_event_type UNIQUE (endpoint_id, event_type)
);
CREATE INDEX IF NOT EXISTS ix_subscriptions_tenant_event_active ON subscriptions (tenant_id, event_type) WHERE is_active;

CREATE TABLE IF NOT EXISTS deliveries (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    event_id uuid NOT NULL REFERENCES events(id) ON DELETE RESTRICT,
    endpoint_id uuid NOT NULL REFERENCES endpoints(id) ON DELETE RESTRICT,
    partition_key varchar(255) NOT NULL,
    sequence_no integer NOT NULL CHECK (sequence_no > 0),
    status delivery_status NOT NULL DEFAULT 'PENDING',
    attempt_count integer NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    next_attempt_at timestamptz,
    locked_by varchar(255),
    lease_until timestamptz,
    last_http_status integer,
    last_error text,
    dlq_reason text,
    delivered_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uq_deliveries_event_endpoint UNIQUE (event_id, endpoint_id),
    CONSTRAINT uq_deliveries_endpoint_partition_sequence UNIQUE (endpoint_id, partition_key, sequence_no)
);
CREATE INDEX IF NOT EXISTS ix_deliveries_tenant_schedulable ON deliveries (tenant_id, status, next_attempt_at, created_at);
CREATE INDEX IF NOT EXISTS ix_deliveries_ordering ON deliveries (endpoint_id, partition_key, sequence_no, status);
CREATE INDEX IF NOT EXISTS ix_deliveries_expired_lease ON deliveries (lease_until) WHERE status = 'PROCESSING';

CREATE TABLE IF NOT EXISTS delivery_attempts (
    id uuid PRIMARY KEY,
    delivery_id uuid NOT NULL REFERENCES deliveries(id) ON DELETE RESTRICT,
    attempt_number integer NOT NULL CHECK (attempt_number > 0),
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    http_status integer,
    response_excerpt text,
    error_message text,
    duration_ms integer CHECK (duration_ms IS NULL OR duration_ms >= 0),
    CONSTRAINT uq_delivery_attempts_delivery_number UNIQUE (delivery_id, attempt_number)
);
CREATE TABLE IF NOT EXISTS outbox (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    event_id uuid NOT NULL REFERENCES events(id) ON DELETE RESTRICT,
    message_type varchar(100) NOT NULL,
    published_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_outbox_unpublished ON outbox (created_at) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS tenant_scheduling_state (
    tenant_id uuid PRIMARY KEY REFERENCES tenants(id) ON DELETE RESTRICT,
    weight integer NOT NULL DEFAULT 1 CHECK (weight > 0),
    deficit integer NOT NULL DEFAULT 0,
    quantum integer NOT NULL DEFAULT 1 CHECK (quantum > 0),
    last_scheduled_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS endpoint_signing_keys (
    id uuid PRIMARY KEY,
    endpoint_id uuid NOT NULL REFERENCES endpoints(id) ON DELETE RESTRICT,
    key_id varchar(255) NOT NULL,
    encrypted_secret bytea NOT NULL,
    is_active boolean NOT NULL DEFAULT true,
    valid_from timestamptz NOT NULL,
    valid_until timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT uq_endpoint_signing_keys_endpoint_key UNIQUE (endpoint_id, key_id),
    CONSTRAINT ck_endpoint_signing_keys_validity CHECK (valid_until IS NULL OR valid_until >= valid_from)
);
CREATE INDEX IF NOT EXISTS ix_endpoint_signing_keys_active ON endpoint_signing_keys (endpoint_id, valid_from, valid_until) WHERE is_active;
CREATE TABLE IF NOT EXISTS event_streams (
    tenant_id uuid NOT NULL REFERENCES tenants(id) ON DELETE RESTRICT,
    partition_key varchar(255) NOT NULL,
    contiguous_sequence integer NOT NULL DEFAULT 0 CHECK (contiguous_sequence >= 0),
    PRIMARY KEY (tenant_id, partition_key)
);
CREATE INDEX IF NOT EXISTS ix_event_streams_tenant_partition ON event_streams (tenant_id, partition_key);

-- Add required uniqueness constraints if a prior partial bootstrap created tables first.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_events_tenant_producer_event') THEN
        ALTER TABLE events ADD CONSTRAINT uq_events_tenant_producer_event UNIQUE (tenant_id, producer_event_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_events_tenant_partition_sequence') THEN
        ALTER TABLE events ADD CONSTRAINT uq_events_tenant_partition_sequence UNIQUE (tenant_id, partition_key, sequence_no);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_endpoints_tenant_name') THEN
        ALTER TABLE endpoints ADD CONSTRAINT uq_endpoints_tenant_name UNIQUE (tenant_id, name);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_endpoints_id_tenant') THEN
        ALTER TABLE endpoints ADD CONSTRAINT uq_endpoints_id_tenant UNIQUE (id, tenant_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'fk_subscriptions_endpoint_tenant') THEN
        ALTER TABLE subscriptions ADD CONSTRAINT fk_subscriptions_endpoint_tenant
            FOREIGN KEY (endpoint_id, tenant_id) REFERENCES endpoints(id, tenant_id) ON DELETE RESTRICT;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_subscriptions_endpoint_event_type') THEN
        ALTER TABLE subscriptions ADD CONSTRAINT uq_subscriptions_endpoint_event_type UNIQUE (endpoint_id, event_type);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_deliveries_event_endpoint') THEN
        ALTER TABLE deliveries ADD CONSTRAINT uq_deliveries_event_endpoint UNIQUE (event_id, endpoint_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_deliveries_endpoint_partition_sequence') THEN
        ALTER TABLE deliveries ADD CONSTRAINT uq_deliveries_endpoint_partition_sequence UNIQUE (endpoint_id, partition_key, sequence_no);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_delivery_attempts_delivery_number') THEN
        ALTER TABLE delivery_attempts ADD CONSTRAINT uq_delivery_attempts_delivery_number UNIQUE (delivery_id, attempt_number);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'uq_endpoint_signing_keys_endpoint_key') THEN
        ALTER TABLE endpoint_signing_keys ADD CONSTRAINT uq_endpoint_signing_keys_endpoint_key UNIQUE (endpoint_id, key_id);
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conname = 'ck_endpoint_signing_keys_validity') THEN
        ALTER TABLE endpoint_signing_keys ADD CONSTRAINT ck_endpoint_signing_keys_validity
            CHECK (valid_until IS NULL OR valid_until >= valid_from);
    END IF;
END $$;

COMMIT;
