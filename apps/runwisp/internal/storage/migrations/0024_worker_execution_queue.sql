-- SPDX-FileCopyrightText: PoppyCake, s.r.o.
-- SPDX-License-Identifier: GPL-3.0-or-later

-- Controller-owned pending executions. Commands remain in the Controller
-- database and are never copied into the Worker's local run store.
CREATE TABLE worker_execution_queue (
    run_id TEXT PRIMARY KEY NOT NULL,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    task_id TEXT NOT NULL,
    task_name TEXT NOT NULL,
    command TEXT NOT NULL,
    run_kind TEXT NOT NULL CHECK (run_kind IN ('manual', 'scheduled')),
    queued_at_ms INTEGER NOT NULL,
    expires_at_ms INTEGER
);

CREATE INDEX worker_execution_queue_worker_order_idx
    ON worker_execution_queue(worker_id, queued_at_ms, run_id);

CREATE UNIQUE INDEX worker_execution_queue_task_idx
    ON worker_execution_queue(worker_id, task_id);
