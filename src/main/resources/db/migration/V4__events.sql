ALTER TABLE workflow_run ADD COLUMN trace_parent text;

CREATE TABLE outbox_event (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id     uuid        NOT NULL DEFAULT gen_random_uuid(),
    run_id       uuid        NOT NULL,
    type         text        NOT NULL,
    step         text,
    attempt      int,
    occurred_at  timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_event_unpublished ON outbox_event (id) WHERE published_at IS NULL;
CREATE INDEX outbox_event_published ON outbox_event (published_at) WHERE published_at IS NOT NULL;

CREATE TABLE dashboard_event (
    event_id    uuid PRIMARY KEY,
    received_id bigint GENERATED ALWAYS AS IDENTITY,
    run_id      uuid        NOT NULL,
    type        text        NOT NULL,
    step        text,
    occurred_at timestamptz NOT NULL
);

CREATE INDEX dashboard_event_run ON dashboard_event (run_id, received_id);
CREATE INDEX dashboard_event_newest ON dashboard_event (received_id DESC);
