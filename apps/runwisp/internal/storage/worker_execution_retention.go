// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"time"
	"fmt"
)

// DeleteWorkerExecutionsBefore removes at most limit terminal executions
// dispatched before cutoff. Output rows are removed by the foreign-key cascade.
// Non-terminal executions, including completing executions with output still
// in flight, are never eligible for deletion.
func (db *SQLiteDatabase) DeleteWorkerExecutionsBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	if cutoff.IsZero() || limit < 1 || limit > 1000 {
		return 0, fmt.Errorf("cutoff and a deletion limit between 1 and 1000 are required")
	}
	result, err := db.db.ExecContext(ctx, `DELETE FROM worker_executions
		WHERE run_id IN (
			SELECT run_id FROM worker_executions
			WHERE dispatched_at_ms < ?
				AND status IN ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted', 'rejected')
			ORDER BY dispatched_at_ms ASC, run_id ASC
			LIMIT ?
		)`, cutoff.UTC().UnixMilli(), limit)
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}
