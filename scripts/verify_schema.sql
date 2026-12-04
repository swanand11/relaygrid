\set ON_ERROR_STOP on
SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
  AND table_name <> 'alembic_version'
ORDER BY table_name;
DO $$
DECLARE table_count integer;
DECLARE expected text[] := ARRAY['deliveries','delivery_attempts','delivery_resolution_audit','endpoint_circuit_breakers','endpoint_circuit_failures','endpoint_rate_limit_state','endpoint_signing_keys','endpoints','event_streams','events','outbox','subscriptions','tenant_scheduling_state','tenants'];
DECLARE actual text[];
DECLARE expected_constraints text[] := ARRAY[
    'uq_events_tenant_producer_event', 'uq_events_tenant_partition_sequence',
    'uq_endpoints_tenant_name', 'uq_endpoints_id_tenant',
    'fk_subscriptions_endpoint_tenant', 'uq_subscriptions_endpoint_event_type',
    'uq_deliveries_event_endpoint', 'uq_deliveries_endpoint_partition_sequence',
    'uq_delivery_attempts_delivery_number', 'uq_endpoint_signing_keys_endpoint_key',
    'ck_endpoint_signing_keys_validity', 'uq_delivery_resolution_audit_delivery'
];
DECLARE expected_indexes text[] := ARRAY[
    'ix_events_tenant_partition_sequence', 'ix_subscriptions_tenant_event_active',
    'ix_deliveries_tenant_schedulable', 'ix_deliveries_ordering',
    'ix_deliveries_expired_lease', 'ix_outbox_unpublished',
    'ix_endpoint_signing_keys_active', 'ix_event_streams_tenant_partition', 'ix_endpoint_circuit_failures_window',
    'ix_outbox_unpublished_claim'
];
BEGIN
    SELECT array_agg(table_name::text ORDER BY table_name::text) INTO actual
    FROM information_schema.tables
    WHERE table_schema = 'public' AND table_type = 'BASE TABLE'
      AND table_name <> 'alembic_version';
    -- Alembic's migration bookkeeping table is infrastructure metadata, not
    -- part of the frozen application table contract.
    table_count := cardinality(actual);
    IF table_count <> 14 OR actual <> expected THEN
        RAISE EXCEPTION 'Expected ten shared contract tables plus four Component 5 tables, got %: %', table_count, actual;
    END IF;
    -- Eight explicitly named secondary indexes plus primary-key/unique indexes.
    IF (SELECT count(*) FROM pg_indexes WHERE schemaname = 'public') < 8 THEN
        RAISE EXCEPTION 'Expected contract indexes and unique indexes to be present';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_type WHERE typname = 'delivery_status') THEN
        RAISE EXCEPTION 'delivery_status enum missing';
    END IF;
    IF EXISTS (
        SELECT 1 FROM unnest(expected_constraints) AS expected(name)
        WHERE NOT EXISTS (SELECT 1 FROM pg_constraint WHERE connamespace = 'public'::regnamespace AND conname = expected.name)
    ) THEN
        RAISE EXCEPTION 'One or more named contract constraints are missing';
    END IF;
    IF EXISTS (
        SELECT 1 FROM unnest(expected_indexes) AS expected(name)
        WHERE NOT EXISTS (SELECT 1 FROM pg_indexes WHERE schemaname = 'public' AND indexname = expected.name)
    ) THEN
        RAISE EXCEPTION 'One or more named contract indexes are missing';
    END IF;
    IF (SELECT array_agg(enumlabel::text ORDER BY enumsortorder) FROM pg_enum
        JOIN pg_type ON pg_type.oid = pg_enum.enumtypid
        WHERE pg_type.typname = 'delivery_status') <> ARRAY['PENDING','PROCESSING','RETRY_WAIT','DELIVERED','DLQ'] THEN
        RAISE EXCEPTION 'delivery_status values do not match the frozen contract';
    END IF;
END $$;
SELECT tablename, indexname, indexdef FROM pg_indexes WHERE schemaname = 'public' ORDER BY tablename, indexname;
SELECT conrelid::regclass AS table_name, conname, pg_get_constraintdef(oid) AS definition
FROM pg_constraint WHERE connamespace = 'public'::regnamespace ORDER BY conrelid::regclass::text, conname;
