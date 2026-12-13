-- SPDX-FileCopyrightText: PoppyCake, s.r.o.
-- SPDX-License-Identifier: GPL-3.0-or-later

-- Worker identities are provisioned by the Controller. Credentials are stored
-- only as SHA-256 hashes; their plaintext is returned once at creation time.
CREATE TABLE workers (
    worker_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'offline' CHECK (status IN ('online', 'offline')),
    version TEXT NOT NULL DEFAULT '',
    os TEXT NOT NULL DEFAULT '',
    arch TEXT NOT NULL DEFAULT '',
    host TEXT NOT NULL DEFAULT '',
    boot_id TEXT NOT NULL DEFAULT '',
    concurrency INTEGER NOT NULL DEFAULT 1 CHECK (concurrency > 0),
    capabilities_json TEXT NOT NULL DEFAULT '[]',
    session_id TEXT NOT NULL DEFAULT '',
    connected_at TIMESTAMP,
    last_heartbeat_at TIMESTAMP,
    active_count INTEGER NOT NULL DEFAULT 0 CHECK (active_count >= 0),
    capacity INTEGER NOT NULL DEFAULT 0 CHECK (capacity >= 0),
    active_executions_json TEXT NOT NULL DEFAULT '[]',
    disconnected_at TIMESTAMP,
    disconnect_reason TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMP NOT NULL,
    updated_at TIMESTAMP NOT NULL
);

CREATE TABLE worker_credentials (
    credential_id TEXT PRIMARY KEY,
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    token_hash BLOB NOT NULL UNIQUE,
    created_at TIMESTAMP NOT NULL,
    last_used_at TIMESTAMP,
    revoked_at TIMESTAMP
);

CREATE INDEX worker_credentials_worker_id_idx ON worker_credentials(worker_id);
CREATE INDEX workers_status_idx ON workers(status);
