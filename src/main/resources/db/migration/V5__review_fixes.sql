CREATE INDEX workflow_run_finished ON workflow_run (updated_at)
    WHERE status IN ('COMPLETED', 'FAILED', 'CANCELLED');

ALTER TABLE api_key ADD COLUMN from_config boolean NOT NULL DEFAULT false;
UPDATE api_key SET from_config = true;
