// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"fmt"
	"time"

)

// CountWorkerExecutionRetentionRecords returns total metadata and output row counts.
func (db *SQLiteDatabase) CountWorkerExecutionRetentionRecords(ctx context.Context) (int64, int64, error) {
	var executions, outputRecords int64
	if err := db.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM worker_executions").Scan(&executions); err != nil {
		return 0, 0, err
	}
	if err := db.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM worker_execution_output").Scan(&outputRecords); err != nil {
		return 0, 0, err
	}
	return executions, outputRecords, nil
}

// DeleteWorkerExecutionsBefore removes at most limit terminal executions
// dispatched before cutoff. Output rows are deleted explicitly in the same
// transaction so cleanup does not depend on SQLite foreign-key enforcement
// being enabled on the active connection. Incomplete executions, including
// completing executions with output still in flight, are never eligible.
func (db *SQLiteDatabase) DeleteWorkerExecutionsBefore(ctx context.Context, cutoff time.Time, limit int) (int64, error) {
	if cutoff.IsZero() || limit < 1 || limit > 1000 {
		return 0, fmt.Errorf("cutoff and a deletion limit between 1 and 1000 are required")
	}

	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	const eligible = `SELECT run_id FROM worker_executions
		WHERE dispatched_at_ms < ?
			AND status IN ('succeeded', 'failed', 'cancelled', 'timed_out', 'interrupted', 'rejected')
		ORDER BY dispatched_at_ms ASC, run_id ASC
		LIMIT ?`
	args := []any{cutoff.UTC().UnixMilli(), limit}

	if _, err := tx.ExecContext(ctx, `DELETE FROM worker_execution_output
		WHERE run_id IN (`+eligible+`)`, args...); err != nil {
		return 0, err
	}
	result, err := tx.ExecContext(ctx, `DELETE FROM worker_executions
		WHERE run_id IN (`+eligible+`)`, args...)
	if err != nil {
		return 0, err
	}
	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return deleted, nil
}
