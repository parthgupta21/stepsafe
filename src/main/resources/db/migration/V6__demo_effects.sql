CREATE TABLE demo_effect (
    idempotency_key text PRIMARY KEY,
    calls           int NOT NULL DEFAULT 1
);
