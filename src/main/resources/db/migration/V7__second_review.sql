-- jsonb reorders object keys, so a replayed step could return its map in a different order.
ALTER TABLE workflow_step ALTER COLUMN result TYPE json;

CREATE INDEX dashboard_event_age ON dashboard_event (occurred_at);
