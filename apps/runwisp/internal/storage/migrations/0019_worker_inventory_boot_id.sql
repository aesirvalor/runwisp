-- SPDX-FileCopyrightText: PoppyCake, s.r.o.
-- SPDX-License-Identifier: GPL-3.0-or-later

-- The current session boot id and the boot id associated with the last
-- persisted inventory can differ briefly after reconnect. Keeping both lets
-- the Controller reconcile old active executions before the first new
-- heartbeat replaces that inventory.
ALTER TABLE workers ADD COLUMN inventory_boot_id TEXT NOT NULL DEFAULT '';
