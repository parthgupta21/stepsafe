ALTER TABLE workflow_run
    ADD COLUMN lease_owner    text,
    ADD COLUMN lease_token    bigint NOT NULL DEFAULT 0,
    ADD COLUMN lease_until    timestamptz,
    ADD COLUMN recovery_count int    NOT NULL DEFAULT 0;

UPDATE workflow_run SET status = 'READY' WHERE status = 'RUNNING';

CREATE INDEX workflow_run_lease ON workflow_run (lease_until) WHERE status = 'RUNNING';
