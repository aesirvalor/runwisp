// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"fmt"
	"time"
)

// FailStaleWorkerExecutions marks running executions failed after six hours
// without a supervisor heartbeat, but only while the same Worker session is
// still online. A missing heartbeat never starts this timeout.
func (db *SQLiteDatabase) FailStaleWorkerExecutions(ctx context.Context, workerID, sessionID string, cutoff, now time.Time) ([]WorkerExecution, error) {
	if workerID == "" || sessionID == "" || cutoff.IsZero() || now.IsZero() {
		return nil, fmt.Errorf("worker ID, session ID, cutoff, and current time are required")
	}
	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `SELECT e.run_id, e.task_id, e.task_name, e.last_heartbeat_at_ms
		FROM worker_executions e
		INNER JOIN workers w ON w.worker_id = e.worker_id
		WHERE e.worker_id = ? AND w.session_id = ? AND w.status = 'online'
			AND e.status = 'running' AND e.last_heartbeat_at_ms IS NOT NULL
			AND e.last_heartbeat_at_ms <= ?`,
		workerID, sessionID, cutoff.UTC().UnixMilli())
	if err != nil {
		return nil, err
	}
	var stale []WorkerExecution
	for rows.Next() {
		var rec WorkerExecution
		var heartbeat int64
		if err := rows.Scan(&rec.RunID, &rec.TaskID, &rec.TaskName, &heartbeat); err != nil {
			rows.Close()
			return nil, err
		}
		rec.WorkerID = workerID
		rec.Status = "failed"
		heartbeatAt := time.UnixMilli(heartbeat).UTC()
		rec.LastHeartbeatAt = &heartbeatAt
		stale = append(stale, rec)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for i := range stale {
		result, err := tx.ExecContext(ctx, `UPDATE worker_executions
			SET status='failed', finished_at_ms=?, error=?, completion_status='failed', completion_last_output_sequence=last_output_sequence, updated_at_ms=?
			WHERE worker_id=? AND run_id=? AND status='running'
				AND last_heartbeat_at_ms IS NOT NULL AND last_heartbeat_at_ms <= ?
				AND EXISTS (SELECT 1 FROM workers w WHERE w.worker_id=? AND w.session_id=? AND w.status='online')`,
			now.UTC().UnixMilli(), "execution supervisor heartbeat timed out after 6 hours",
			now.UTC().UnixMilli(), workerID, stale[i].RunID, cutoff.UTC().UnixMilli(), workerID, sessionID)
		if err != nil {
			return nil, err
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if changed == 0 {
			stale[i].Status = ""
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	failed := stale[:0]
	for _, rec := range stale {
		if rec.Status == "failed" {
			failed = append(failed, rec)
		}
	}
	return failed, nil
}

