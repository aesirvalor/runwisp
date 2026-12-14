-- Controller-owned remote execution definitions. Scheduling remains in the
-- daemon's shared cron engine; this table stores only durable configuration.
CREATE TABLE worker_execution_definitions (
    execution_id TEXT PRIMARY KEY NOT NULL,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE RESTRICT,
    name TEXT NOT NULL,
    cron TEXT NOT NULL,
    command TEXT NOT NULL,
    enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
    created_at_ms INTEGER NOT NULL,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX worker_execution_definitions_worker_idx
    ON worker_execution_definitions(worker_id, enabled);
