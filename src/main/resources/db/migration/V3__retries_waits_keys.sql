ALTER TABLE workflow_run
    ADD COLUMN cancel_requested boolean NOT NULL DEFAULT false;

CREATE INDEX workflow_run_newest ON workflow_run (created_at DESC, id DESC);

ALTER TABLE workflow_step
    ADD COLUMN status   text NOT NULL DEFAULT 'COMPLETED'
        CHECK (status IN ('COMPLETED', 'RETRYING', 'FAILED', 'WAITING')),
    ADD COLUMN attempts int  NOT NULL DEFAULT 1,
    ADD COLUMN error    text,
    ALTER COLUMN completed_at DROP NOT NULL,
    ALTER COLUMN completed_at DROP DEFAULT;

CREATE TABLE api_key (
    key_hash   text PRIMARY KEY,
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);
