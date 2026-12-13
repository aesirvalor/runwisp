-- SPDX-FileCopyrightText: PoppyCake, s.r.o.
-- SPDX-License-Identifier: GPL-3.0-or-later

-- Controller-side durable execution state and the output received from Workers.
CREATE TABLE worker_executions (
    run_id TEXT PRIMARY KEY,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    task_id TEXT NOT NULL,
    task_name TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN (
        'dispatched', 'accepted', 'running', 'completing',
        'succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted', 'rejected'
    )),
    dispatched_at_ms INTEGER NOT NULL,
    accepted_at_ms INTEGER,
    started_at_ms INTEGER,
    finished_at_ms INTEGER,
    exit_code INTEGER,
    error TEXT NOT NULL DEFAULT '',
    rejection_code TEXT NOT NULL DEFAULT '',
    last_output_sequence INTEGER NOT NULL DEFAULT -1,
    completion_status TEXT NOT NULL DEFAULT '',
    completion_last_output_sequence INTEGER NOT NULL DEFAULT -1,
    updated_at_ms INTEGER NOT NULL
);

CREATE INDEX worker_executions_worker_created_idx
    ON worker_executions(worker_id, dispatched_at_ms DESC);
CREATE INDEX worker_executions_task_created_idx
    ON worker_executions(task_id, dispatched_at_ms DESC);

CREATE TABLE worker_execution_output (
    run_id TEXT NOT NULL REFERENCES worker_executions(run_id) ON DELETE CASCADE,
    sequence INTEGER NOT NULL CHECK (sequence >= 0),
    stream TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr')),
    data TEXT NOT NULL,
    created_at_ms INTEGER NOT NULL,
    PRIMARY KEY (run_id, sequence)
);
