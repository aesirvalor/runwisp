-- SPDX-FileCopyrightText: PoppyCake, s.r.o.
-- SPDX-License-Identifier: GPL-3.0-or-later

-- Clarify that this field identifies the credential authenticated by the
-- worker's currently online session.
ALTER TABLE workers RENAME COLUMN session_credential_id TO online_stat_session_cert_id;
