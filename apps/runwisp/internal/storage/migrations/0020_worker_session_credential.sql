-- SPDX-FileCopyrightText: PoppyCake, s.r.o.
-- SPDX-License-Identifier: GPL-3.0-or-later

-- Remember which credential authenticated the current socket so revocation
-- also invalidates heartbeats from an already-connected worker.
ALTER TABLE workers ADD COLUMN session_credential_id TEXT NOT NULL DEFAULT '';
