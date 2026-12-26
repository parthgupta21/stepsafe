CREATE TABLE workflow_run (
    id               uuid PRIMARY KEY,
    workflow_name    text        NOT NULL,
    workflow_version int         NOT NULL,
    idempotency_key  text        NOT NULL,
    status           text        NOT NULL DEFAULT 'READY',
    input            jsonb       NOT NULL,
    output           jsonb,
    error            text,
    ready_at         timestamptz NOT NULL DEFAULT now(),
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (workflow_name, idempotency_key),
    CHECK (status IN ('READY', 'RUNNING', 'WAITING', 'COMPLETED', 'FAILED', 'CANCELLED'))
);

CREATE INDEX workflow_run_ready ON workflow_run (ready_at) WHERE status = 'READY';

CREATE TABLE workflow_step (
    run_id       uuid        NOT NULL REFERENCES workflow_run (id) ON DELETE CASCADE,
    position     int         NOT NULL,
    name         text        NOT NULL,
    result       jsonb,
    completed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, position),
    UNIQUE (run_id, name)
);
