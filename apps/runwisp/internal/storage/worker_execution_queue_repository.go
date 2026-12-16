// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// QueuedWorkerExecution is a durable execution waiting for a slot on its
// assigned Worker. The command is retained only by the Controller.
type QueuedWorkerExecution struct {
	RunID     string
	WorkerID  string
	TaskID    string
	TaskName  string
	Command   string
	RunKind   string
	QueuedAt  time.Time
	ExpiresAt *time.Time
}

var (
	ErrWorkerExecutionAlreadyQueued = errors.New("task already has a queued execution")
	ErrWorkerExecutionAlreadyActive = errors.New("task already has an active execution")
	ErrQueuedWorkerExecutionNotFound = errors.New("queued worker execution not found")
)

// EnqueueWorkerExecution persists a pending manual or scheduled run. A task
// may have only one queued or active run on its assigned Worker.
func (db *SQLiteDatabase) EnqueueWorkerExecution(ctx context.Context, queued QueuedWorkerExecution) error {
	if queued.RunID == "" || queued.WorkerID == "" || queued.TaskID == "" ||
		queued.TaskName == "" || queued.Command == "" ||
		(queued.RunKind != "manual" && queued.RunKind != "scheduled") ||
		queued.QueuedAt.IsZero() {
		return fmt.Errorf("invalid queued worker execution")
	}
	if queued.RunKind == "manual" && queued.ExpiresAt != nil {
		return fmt.Errorf("manual worker executions cannot expire")
	}
	if queued.RunKind == "scheduled" && (queued.ExpiresAt == nil || !queued.ExpiresAt.After(queued.QueuedAt)) {
		return fmt.Errorf("scheduled worker executions require an expiry after queue time")
	}

	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()

	var workerExists int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id=?)`, queued.WorkerID).Scan(&workerExists); err != nil {
		return err
	}
	if workerExists == 0 {
		return ErrWorkerNotFound
	}

	var active int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM worker_executions
		WHERE worker_id=? AND task_id=?
		  AND status IN ('dispatched','accepted','running','completing')
	)`, queued.WorkerID, queued.TaskID).Scan(&active); err != nil {
		return err
	}
	if active != 0 {
		return ErrWorkerExecutionAlreadyActive
	}

	var existing int
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM worker_execution_queue WHERE worker_id=? AND task_id=?
	)`, queued.WorkerID, queued.TaskID).Scan(&existing); err != nil {
		return err
	}
	if existing != 0 {
		return ErrWorkerExecutionAlreadyQueued
	}

	var expires any
	if queued.ExpiresAt != nil {
		expires = queued.ExpiresAt.UTC().UnixMilli()
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO worker_execution_queue
		(run_id, worker_id, task_id, task_name, command, run_kind, queued_at_ms, expires_at_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		queued.RunID, queued.WorkerID, queued.TaskID, queued.TaskName, queued.Command,
		queued.RunKind, queued.QueuedAt.UTC().UnixMilli(), expires)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// ListQueuedWorkerExecutions returns a Worker's pending runs in FIFO order.
func (db *SQLiteDatabase) ListQueuedWorkerExecutions(ctx context.Context, workerID string) ([]QueuedWorkerExecution, error) {
	rows, err := db.db.QueryContext(ctx, `SELECT run_id, worker_id, task_id, task_name, command,
		run_kind, queued_at_ms, expires_at_ms
		FROM worker_execution_queue WHERE worker_id=?
		ORDER BY queued_at_ms, run_id`, workerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	items := make([]QueuedWorkerExecution, 0)
	for rows.Next() {
		var item QueuedWorkerExecution
		var queuedAt int64
		var expiresAt sql.NullInt64
		if err := rows.Scan(&item.RunID, &item.WorkerID, &item.TaskID, &item.TaskName,
			&item.Command, &item.RunKind, &queuedAt, &expiresAt); err != nil {
			return nil, err
		}
		item.QueuedAt = time.UnixMilli(queuedAt).UTC()
		if expiresAt.Valid {
			value := time.UnixMilli(expiresAt.Int64).UTC()
			item.ExpiresAt = &value
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// CancelQueuedWorkerExecution removes one pending run. It does not affect an
// execution that has already been claimed and dispatched.
func (db *SQLiteDatabase) CancelQueuedWorkerExecution(ctx context.Context, workerID, runID string) error {
	result, err := db.db.ExecContext(ctx, `DELETE FROM worker_execution_queue WHERE worker_id=? AND run_id=?`, workerID, runID)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed == 0 {
		return ErrQueuedWorkerExecutionNotFound
	}
	return nil
}

// ExpireQueuedWorkerExecutions removes scheduled runs whose validity window
// has ended. Manual runs have no expiry and are never selected.
func (db *SQLiteDatabase) ExpireQueuedWorkerExecutions(ctx context.Context, workerID string, now time.Time) ([]QueuedWorkerExecution, error) {
	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `SELECT run_id, worker_id, task_id, task_name, command,
		run_kind, queued_at_ms, expires_at_ms
		FROM worker_execution_queue
		WHERE worker_id=? AND run_kind='scheduled' AND expires_at_ms<=?
		ORDER BY queued_at_ms, run_id`, workerID, now.UTC().UnixMilli())
	if err != nil {
		return nil, err
	}
	items := make([]QueuedWorkerExecution, 0)
	for rows.Next() {
		var item QueuedWorkerExecution
		var queuedAt int64
		var expiresAt sql.NullInt64
		if err := rows.Scan(&item.RunID, &item.WorkerID, &item.TaskID, &item.TaskName,
			&item.Command, &item.RunKind, &queuedAt, &expiresAt); err != nil {
			rows.Close()
			return nil, err
		}
		item.QueuedAt = time.UnixMilli(queuedAt).UTC()
		if expiresAt.Valid {
			value := time.UnixMilli(expiresAt.Int64).UTC()
			item.ExpiresAt = &value
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	for _, item := range items {
		if _, err := tx.ExecContext(ctx, `DELETE FROM worker_execution_queue WHERE worker_id=? AND run_id=?`, workerID, item.RunID); err != nil {
			return nil, err
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return items, nil
}

// ClaimQueuedWorkerExecution atomically removes and returns the oldest pending
// run. Callers must enforce the Worker's concurrency limit before claiming.
func (db *SQLiteDatabase) ClaimQueuedWorkerExecution(ctx context.Context, workerID string, now time.Time) (*QueuedWorkerExecution, error) {
	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback() }()

	var item QueuedWorkerExecution
	var queuedAt int64
	var expiresAt sql.NullInt64
	err = tx.QueryRowContext(ctx, `SELECT run_id, worker_id, task_id, task_name, command,
		run_kind, queued_at_ms, expires_at_ms
		FROM worker_execution_queue WHERE worker_id=?
		ORDER BY queued_at_ms, run_id LIMIT 1`, workerID).Scan(
		&item.RunID, &item.WorkerID, &item.TaskID, &item.TaskName,
		&item.Command, &item.RunKind, &queuedAt, &expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	item.QueuedAt = time.UnixMilli(queuedAt).UTC()
	if expiresAt.Valid {
		value := time.UnixMilli(expiresAt.Int64).UTC()
		item.ExpiresAt = &value
	}
	if item.RunKind == "scheduled" && item.ExpiresAt != nil && !item.ExpiresAt.After(now) {
		return nil, fmt.Errorf("queued scheduled execution %q has expired", item.RunID)
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM worker_execution_queue WHERE worker_id=? AND run_id=?`, workerID, item.RunID); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &item, nil
}
