-- SPDX-FileCopyrightText: PoppyCake, s.r.o.
-- SPDX-License-Identifier: GPL-3.0-or-later

-- Pending manual requests are Controller runtime state, never durable data.
DROP TABLE IF EXISTS worker_execution_queue;
