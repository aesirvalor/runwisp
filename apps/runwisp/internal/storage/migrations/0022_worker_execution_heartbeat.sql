-- SPDX-FileCopyrightText: PoppyCake, s.r.o.
-- SPDX-License-Identifier: GPL-3.0-or-later

ALTER TABLE worker_executions
    ADD COLUMN last_heartbeat_at_ms INTEGER;
