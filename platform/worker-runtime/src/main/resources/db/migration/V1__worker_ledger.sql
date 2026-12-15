CREATE TABLE command_inbox (
    tenant_id text NOT NULL,
    event_id text NOT NULL,
    fingerprint text NOT NULL,
    PRIMARY KEY (tenant_id, event_id)
);

CREATE TABLE command_quarantine (
    topic text NOT NULL,
    partition_id integer NOT NULL,
    record_offset bigint NOT NULL,
    fingerprint text NOT NULL,
    reason text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (topic, partition_id, record_offset)
);

CREATE TABLE control_inbox (
    tenant_id text NOT NULL,
    control_request_id text NOT NULL,
    binding text NOT NULL,
    control_action text NOT NULL,
    PRIMARY KEY (tenant_id, control_request_id)
);
CREATE INDEX control_binding_idx ON control_inbox (binding, control_action);

CREATE TABLE attempt_intent (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id text NOT NULL,
    job_run_id text NOT NULL,
    attempt_id text NOT NULL,
    idempotency_key text NOT NULL,
    fingerprint text NOT NULL,
    binding text NOT NULL,
    command_json text NOT NULL,
    state text NOT NULL DEFAULT 'PENDING',
    native_id text,
    sequence bigint NOT NULL DEFAULT 0,
    fence bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    available_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, job_run_id, attempt_id),
    UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX attempt_available_idx ON attempt_intent (available_at, id)
    WHERE state IN ('PENDING', 'DISPATCHING', 'SUBMITTED', 'RUNNING');

CREATE TABLE observation_outbox (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    attempt_id bigint NOT NULL REFERENCES attempt_intent (id),
    sequence bigint NOT NULL,
    event_id text NOT NULL UNIQUE,
    partition_key text NOT NULL,
    topic text NOT NULL,
    payload text NOT NULL,
    fence bigint NOT NULL DEFAULT 0,
    lease_until timestamptz,
    published_at timestamptz,
    UNIQUE (attempt_id, sequence)
);
CREATE INDEX outbox_unpublished_idx ON observation_outbox (id) WHERE published_at IS NULL;
CREATE INDEX outbox_attempt_idx ON observation_outbox (attempt_id, sequence) WHERE published_at IS NULL;
