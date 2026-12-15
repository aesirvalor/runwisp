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

const maxWorkerOutputChunkBytes = 64 << 10
const workerExecutionHeartbeatTimeout = 6 * time.Hour

var (
	ErrWorkerExecutionNotFound = errors.New("worker execution not found")
	ErrWorkerExecutionConflict = errors.New("worker execution identity conflict")
	ErrWorkerOutputSequenceGap = errors.New("worker output sequence gap")
	ErrWorkerOutputConflict    = errors.New("worker output sequence conflict")
	ErrWorkerExecutionState    = errors.New("invalid worker execution state")
)

// WorkerExecution is the Controller's durable record of one Worker run.
type WorkerExecution struct {
	RunID                        string
	WorkerID                     string
	TaskID                       string
	TaskName                     string
	Status                       string
	DispatchedAt                 time.Time
	AcceptedAt                   *time.Time
	StartedAt                    *time.Time
	LastHeartbeatAt              *time.Time
	FinishedAt                   *time.Time
	ExitCode                     *int
	Error                        string
	LastOutputSequence           int64
	RejectionCode                string
	CompletionStatus             string
	CompletionLastOutputSequence int64
}

// WorkerExecutionOutputChunk is one ordered stdout/stderr chunk.
type WorkerExecutionOutputChunk struct {
	Sequence int64
	Stream   string
	Data     string
}

// CreateDispatchedWorkerExecution records the run before the Controller sends
// execution:dispatch. This makes dispatch durable across Controller restarts.
func (db *SQLiteDatabase) CreateDispatchedWorkerExecution(ctx context.Context, workerID, runID, taskID, taskName string, dispatchedAt time.Time) (*WorkerExecution, bool, error) {
	if workerID == "" || runID == "" || taskID == "" || taskName == "" {
		return nil, false, fmt.Errorf("worker id, run id, task id, and task name are required")
	}
	var workerExists bool
	if err := db.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id = ?)`, workerID).Scan(&workerExists); err != nil {
		return nil, false, err
	}
	if !workerExists {
		return nil, false, ErrWorkerNotFound
	}
	now := dispatchedAt.UTC().UnixMilli()
	result, err := db.db.ExecContext(ctx, `INSERT INTO worker_executions
		(run_id, worker_id, task_id, task_name, status, dispatched_at_ms, updated_at_ms)
		VALUES (?, ?, ?, ?, 'dispatched', ?, ?)
		ON CONFLICT(run_id) DO NOTHING`, runID, workerID, taskID, taskName, now, now)
	if err != nil {
		return nil, false, err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return nil, false, err
	}
	rec, err := db.GetWorkerExecution(ctx, workerID, runID)
	if err != nil {
		return nil, false, err
	}
	if rec.TaskID != taskID || rec.TaskName != taskName {
		return nil, false, ErrWorkerExecutionConflict
	}
	return rec, inserted == 1, nil
}

// AcceptWorkerExecution records the Worker acknowledgement for an existing
// Controller-created dispatch. Duplicate or delayed acknowledgements never
// move a later execution state backwards.
func (db *SQLiteDatabase) AcceptWorkerExecution(ctx context.Context, workerID, runID, taskID string, acceptedAt time.Time) error {
	if workerID == "" || runID == "" || taskID == "" || acceptedAt.IsZero() {
		return fmt.Errorf("worker id, run id, task id, and acceptance time are required")
	}
	result, err := db.db.ExecContext(ctx, `UPDATE worker_executions
		SET status='accepted', accepted_at_ms=?, updated_at_ms=?
		WHERE worker_id=? AND run_id=? AND task_id=? AND status='dispatched'`,
		acceptedAt.UTC().UnixMilli(), time.Now().UTC().UnixMilli(), workerID, runID, taskID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	rec, err := db.GetWorkerExecution(ctx, workerID, runID)
	if err != nil {
		return err
	}
	if rec.TaskID != taskID {
		return ErrWorkerExecutionConflict
	}
	if rec.Status == "accepted" || rec.Status == "running" || rec.Status == "completing" ||
		(isWorkerExecutionTerminal(rec.Status) && rec.Status != "rejected" && rec.AcceptedAt != nil) {
		return nil
	}
	return ErrWorkerExecutionState
}

// RejectWorkerExecution records a dispatch refusal. Repeated identical
// rejection reports are harmless; conflicting terminal reports are rejected.
func (db *SQLiteDatabase) RejectWorkerExecution(ctx context.Context, workerID, runID, taskID, code, message string, rejectedAt time.Time) error {
	if workerID == "" || runID == "" || taskID == "" || code == "" || len(code) > 64 || len(message) > 4096 || rejectedAt.IsZero() {
		return fmt.Errorf("invalid worker rejection payload")
	}
	result, err := db.db.ExecContext(ctx, `UPDATE worker_executions
		SET status='rejected', rejection_code=?, error=?, finished_at_ms=?, updated_at_ms=?
		WHERE worker_id=? AND run_id=? AND task_id=? AND status='dispatched'`,
		code, message, rejectedAt.UTC().UnixMilli(), time.Now().UTC().UnixMilli(), workerID, runID, taskID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	rec, err := db.GetWorkerExecution(ctx, workerID, runID)
	if err != nil {
		return err
	}
	if rec.TaskID != taskID {
		return ErrWorkerExecutionConflict
	}
	if rec.Status == "rejected" && rec.RejectionCode == code && rec.Error == message {
		return nil
	}
	return ErrWorkerExecutionState
}

// FailDispatchedWorkerExecution records a Controller-side failure before a
// dispatch is accepted, such as an assigned Worker being offline at schedule
// time. It is terminal and cannot be revived by a late Worker acknowledgement.
func (db *SQLiteDatabase) FailDispatchedWorkerExecution(ctx context.Context, workerID, runID, taskID, message string, failedAt time.Time) error {
	if workerID == "" || runID == "" || taskID == "" || message == "" || len(message) > 16<<10 || failedAt.IsZero() {
		return fmt.Errorf("invalid undispatched worker execution failure")
	}
	at := failedAt.UTC().UnixMilli()
	result, err := db.db.ExecContext(ctx, `UPDATE worker_executions
		SET status='failed', error=?, finished_at_ms=?, completion_status='failed',
		    completion_last_output_sequence=last_output_sequence, updated_at_ms=?
		WHERE worker_id=? AND run_id=? AND task_id=? AND status='dispatched'`,
		message, at, at, workerID, runID, taskID)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed > 0 {
		return nil
	}
	rec, err := db.GetWorkerExecution(ctx, workerID, runID)
	if err != nil {
		return err
	}
	if rec.TaskID != taskID {
		return ErrWorkerExecutionConflict
	}
	if rec.Status == "failed" && rec.Error == message {
		return nil
	}
	return ErrWorkerExecutionState
}

// StartWorkerExecution records the start transition without moving a terminal
// or already-started execution backwards.
func (db *SQLiteDatabase) StartWorkerExecution(ctx context.Context, workerID, runID, taskID string, startedAt time.Time) error {
	result, err := db.db.ExecContext(ctx, `UPDATE worker_executions
		SET status='running', started_at_ms=COALESCE(started_at_ms, ?), updated_at_ms=?
		WHERE worker_id=? AND run_id=? AND task_id=? AND status='accepted'`,
		startedAt.UTC().UnixMilli(), time.Now().UTC().UnixMilli(), workerID, runID, taskID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	rec, err := db.GetWorkerExecution(ctx, workerID, runID)
	if err != nil {
		return err
	}
	if rec.TaskID != taskID {
		return ErrWorkerExecutionConflict
	}
	if rec.Status == "running" || rec.Status == "completing" || isWorkerExecutionTerminal(rec.Status) {
		return nil
	}
	return ErrWorkerExecutionState
}

// AppendWorkerExecutionOutput persists exactly the next sequence. Repeated
// delivery of an identical existing chunk is acknowledged idempotently.
func (db *SQLiteDatabase) AppendWorkerExecutionOutput(ctx context.Context, workerID, runID, taskID string, chunk WorkerExecutionOutputChunk, now time.Time) (int64, error) {
	if chunk.Sequence < 0 || (chunk.Stream != "stdout" && chunk.Stream != "stderr") || len(chunk.Data) == 0 || len(chunk.Data) > maxWorkerOutputChunkBytes {
		return -1, fmt.Errorf("invalid worker output chunk")
	}
	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return -1, err
	}
	defer func() { _ = tx.Rollback() }()

	var storedTaskID, status, existingStream, existingData string
	var lastSequence, completionSequence int64
	err = tx.QueryRowContext(ctx, `SELECT task_id, status, last_output_sequence, completion_last_output_sequence
		FROM worker_executions WHERE worker_id=? AND run_id=?`, workerID, runID).
		Scan(&storedTaskID, &status, &lastSequence, &completionSequence)
	if errors.Is(err, sql.ErrNoRows) {
		return -1, ErrWorkerExecutionNotFound
	}
	if err != nil {
		return -1, err
	}
	if storedTaskID != taskID {
		return -1, ErrWorkerExecutionConflict
	}
	if chunk.Sequence <= lastSequence {
		err = tx.QueryRowContext(ctx, `SELECT stream, data FROM worker_execution_output WHERE run_id=? AND sequence=?`, runID, chunk.Sequence).
			Scan(&existingStream, &existingData)
		if err != nil {
			return -1, err
		}
		if existingStream != chunk.Stream || existingData != chunk.Data {
			return -1, ErrWorkerOutputConflict
		}
		return lastSequence, tx.Commit()
	}
	if status != "running" && status != "completing" && status != "accepted" {
		return -1, ErrWorkerExecutionState
	}
	if status == "completing" && chunk.Sequence > completionSequence {
		return lastSequence, ErrWorkerExecutionState
	}
	if chunk.Sequence != lastSequence+1 {
		return lastSequence, ErrWorkerOutputSequenceGap
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO worker_execution_output(run_id, sequence, stream, data, created_at_ms)
		VALUES (?, ?, ?, ?, ?)`, runID, chunk.Sequence, chunk.Stream, chunk.Data, now.UTC().UnixMilli()); err != nil {
		return -1, err
	}
	nextStatus := status
	if status == "completing" && chunk.Sequence >= completionSequence {
		var completionStatus string
		if err := tx.QueryRowContext(ctx, `SELECT completion_status FROM worker_executions WHERE run_id=?`, runID).Scan(&completionStatus); err != nil {
			return -1, err
		}
		nextStatus = completionStatus
	}
	if _, err := tx.ExecContext(ctx, `UPDATE worker_executions SET last_output_sequence=?, status=?, updated_at_ms=? WHERE run_id=?`,
		chunk.Sequence, nextStatus, now.UTC().UnixMilli(), runID); err != nil {
		return -1, err
	}
	if err := tx.Commit(); err != nil {
		return -1, err
	}
	return chunk.Sequence, nil
}

// CompleteWorkerExecution stores the terminal report. If output is still in
// flight, status remains completing until the final promised sequence arrives.
func (db *SQLiteDatabase) CompleteWorkerExecution(ctx context.Context, workerID, runID, taskID, status string, finishedAt time.Time, exitCode *int, message string, lastOutputSequence int64) error {
	if !isWorkerExecutionTerminal(status) || status == "rejected" || lastOutputSequence < -1 || len(message) > 16<<10 {
		return fmt.Errorf("invalid worker completion payload")
	}
	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var storedTaskID, currentStatus, existingCompletion string
	var lastSequence, existingFinal int64
	err = tx.QueryRowContext(ctx, `SELECT task_id, status, last_output_sequence, completion_status, completion_last_output_sequence
		FROM worker_executions WHERE worker_id=? AND run_id=?`, workerID, runID).
		Scan(&storedTaskID, &currentStatus, &lastSequence, &existingCompletion, &existingFinal)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrWorkerExecutionNotFound
	}
	if err != nil {
		return err
	}
	if storedTaskID != taskID {
		return ErrWorkerExecutionConflict
	}
	if currentStatus == "dispatched" {
		return ErrWorkerExecutionState
	}
	if isWorkerExecutionTerminal(currentStatus) {
		if existingCompletion == status && existingFinal == lastOutputSequence {
			return nil
		}
		return ErrWorkerExecutionState
	}
	if currentStatus == "completing" {
		if existingCompletion != status || existingFinal != lastOutputSequence {
			return ErrWorkerExecutionState
		}
		return nil
	}
	if lastOutputSequence < lastSequence {
		return fmt.Errorf("completion sequence %d precedes stored output %d", lastOutputSequence, lastSequence)
	}
	nextStatus := status
	if lastSequence < lastOutputSequence {
		nextStatus = "completing"
	}
	var exit any
	if exitCode != nil {
		exit = *exitCode
	}
	_, err = tx.ExecContext(ctx, `UPDATE worker_executions SET status=?, finished_at_ms=?, exit_code=?, error=?,
		completion_status=?, completion_last_output_sequence=?, updated_at_ms=? WHERE worker_id=? AND run_id=?`,
		nextStatus, finishedAt.UTC().UnixMilli(), exit, message, status, lastOutputSequence,
		time.Now().UTC().UnixMilli(), workerID, runID)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// UpdateWorkerExecutionHeartbeat records progress from the execution supervisor.
// Late heartbeats after a terminal transition are harmless and do not move state.
func (db *SQLiteDatabase) UpdateWorkerExecutionHeartbeat(ctx context.Context, workerID, runID string, sentAt time.Time) error {
	if workerID == "" || runID == "" || sentAt.IsZero() {
		return fmt.Errorf("worker ID, run ID, and heartbeat timestamp are required")
	}
	now := time.Now().UTC()
	cutoff := now.Add(-workerExecutionHeartbeatTimeout).UnixMilli()
	sentAtMs := sentAt.UTC().UnixMilli()
	result, err := db.db.ExecContext(ctx, `UPDATE worker_executions
		SET last_heartbeat_at_ms=MAX(COALESCE(last_heartbeat_at_ms, ?), ?), updated_at_ms=?
		WHERE worker_id=? AND run_id=? AND status='running'
			AND (last_heartbeat_at_ms IS NULL OR last_heartbeat_at_ms > ?)`,
		sentAtMs, sentAtMs, now.UnixMilli(), workerID, runID, cutoff)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	rec, err := db.GetWorkerExecution(ctx, workerID, runID)
	if err != nil {
		return err
	}
	if isWorkerExecutionTerminal(rec.Status) || rec.Status == "completing" {
		return nil
	}
	// A heartbeat received after the six-hour deadline must not revive the
	// execution. The session timeout sweep will persist the terminal failure.
	if rec.Status == "running" && rec.LastHeartbeatAt != nil &&
		!rec.LastHeartbeatAt.After(now.Add(-workerExecutionHeartbeatTimeout)) {
		return nil
	}
	return ErrWorkerExecutionState
}

// GetWorkerExecution returns one execution belonging to the specified Worker.
func (db *SQLiteDatabase) GetWorkerExecution(ctx context.Context, workerID, runID string) (*WorkerExecution, error) {
	var rec WorkerExecution
	var dispatched, accepted sql.NullInt64
	var started, heartbeat, finished sql.NullInt64
	var exit sql.NullInt64
	err := db.db.QueryRowContext(ctx, `SELECT run_id, worker_id, task_id, task_name, status, dispatched_at_ms, accepted_at_ms,
		started_at_ms, last_heartbeat_at_ms, finished_at_ms, exit_code, error, last_output_sequence, completion_status,
		rejection_code, completion_last_output_sequence FROM worker_executions WHERE worker_id=? AND run_id=?`, workerID, runID).
		Scan(&rec.RunID, &rec.WorkerID, &rec.TaskID, &rec.TaskName, &rec.Status, &dispatched, &accepted,
			&started, &heartbeat, &finished, &exit, &rec.Error, &rec.LastOutputSequence, &rec.CompletionStatus,
			&rec.RejectionCode, &rec.CompletionLastOutputSequence)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrWorkerExecutionNotFound
	}
	if err != nil {
		return nil, err
	}
	rec.DispatchedAt = time.UnixMilli(dispatched.Int64).UTC()
	if accepted.Valid {
		t := time.UnixMilli(accepted.Int64).UTC()
		rec.AcceptedAt = &t
	}
	if started.Valid {
		t := time.UnixMilli(started.Int64).UTC()
		rec.StartedAt = &t
	}
	if heartbeat.Valid {
		t := time.UnixMilli(heartbeat.Int64).UTC()
		rec.LastHeartbeatAt = &t
	}
	if finished.Valid {
		t := time.UnixMilli(finished.Int64).UTC()
		rec.FinishedAt = &t
	}
	if exit.Valid {
		v := int(exit.Int64)
		rec.ExitCode = &v
	}
	return &rec, nil
}

// ListWorkerExecutions returns recent runs for one Worker, newest first.
func (db *SQLiteDatabase) ListWorkerExecutions(ctx context.Context, workerID string, limit, offset int) ([]WorkerExecution, error) {
	return db.ListWorkerExecutionsFiltered(ctx, workerID, limit, offset, nil, nil)
}

// ListWorkerExecutionsFiltered returns runs in the optional dispatched-at
// interval [from, to), newest first. Bounds are absolute instants.
func (db *SQLiteDatabase) ListWorkerExecutionsFiltered(ctx context.Context, workerID string, limit, offset int, from, to *time.Time) ([]WorkerExecution, error) {
	if workerID == "" || limit < 1 || limit > 200 || offset < 0 {
		return nil, fmt.Errorf("worker ID, limit (1-200), and non-negative offset are required")
	}
	if from != nil && to != nil && !from.Before(*to) {
		return nil, fmt.Errorf("from must be earlier than to")
	}
	var fromMS, toMS int64
	if from != nil {
		fromMS = from.UTC().UnixMilli()
	}
	if to != nil {
		toMS = to.UTC().UnixMilli()
	}
	rows, err := db.db.QueryContext(ctx, `SELECT run_id, worker_id, task_id, task_name, status, dispatched_at_ms, accepted_at_ms,
		started_at_ms, last_heartbeat_at_ms, finished_at_ms, exit_code, error, last_output_sequence, completion_status,
		rejection_code, completion_last_output_sequence
		FROM worker_executions
		WHERE worker_id=? AND (?=0 OR dispatched_at_ms>=?) AND (?=0 OR dispatched_at_ms<?)
		ORDER BY dispatched_at_ms DESC, run_id DESC LIMIT ? OFFSET ?`,
		workerID, fromMS, fromMS, toMS, toMS, limit, offset)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]WorkerExecution, 0)
	for rows.Next() {
		var rec WorkerExecution
		var dispatched, accepted, started, heartbeat, finished, exit sql.NullInt64
		if err := rows.Scan(&rec.RunID, &rec.WorkerID, &rec.TaskID, &rec.TaskName, &rec.Status,
			&dispatched, &accepted, &started, &heartbeat, &finished, &exit, &rec.Error,
			&rec.LastOutputSequence, &rec.CompletionStatus, &rec.RejectionCode,
			&rec.CompletionLastOutputSequence); err != nil {
			return nil, err
		}
		rec.DispatchedAt = time.UnixMilli(dispatched.Int64).UTC()
		if accepted.Valid {
			t := time.UnixMilli(accepted.Int64).UTC()
			rec.AcceptedAt = &t
		}
		if started.Valid {
			t := time.UnixMilli(started.Int64).UTC()
			rec.StartedAt = &t
		}
		if heartbeat.Valid {
			t := time.UnixMilli(heartbeat.Int64).UTC()
			rec.LastHeartbeatAt = &t
		}
		if finished.Valid {
			t := time.UnixMilli(finished.Int64).UTC()
			rec.FinishedAt = &t
		}
		if exit.Valid {
			v := int(exit.Int64)
			rec.ExitCode = &v
		}
		items = append(items, rec)
	}
	return items, rows.Err()
}

// ListWorkerExecutionOutput returns persisted chunks in sequence order.
func (db *SQLiteDatabase) ListWorkerExecutionOutput(ctx context.Context, workerID, runID string, afterSequence int64, limit int) ([]WorkerExecutionOutputChunk, error) {
	if limit < 1 || limit > 4096 {
		return nil, fmt.Errorf("worker output limit must be between 1 and 4096")
	}
	if _, err := db.GetWorkerExecution(ctx, workerID, runID); err != nil {
		return nil, err
	}
	rows, err := db.db.QueryContext(ctx, `SELECT sequence, stream, data FROM worker_execution_output
		WHERE run_id=? AND sequence>? ORDER BY sequence LIMIT ?`, runID, afterSequence, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	chunks := make([]WorkerExecutionOutputChunk, 0)
	for rows.Next() {
		var chunk WorkerExecutionOutputChunk
		if err := rows.Scan(&chunk.Sequence, &chunk.Stream, &chunk.Data); err != nil {
			return nil, err
		}
		chunks = append(chunks, chunk)
	}
	return chunks, rows.Err()
}

func isWorkerExecutionTerminal(status string) bool {
	switch status {
	case "succeeded", "failed", "cancelled", "timed_out", "interrupted", "rejected":
		return true
	default:
		return false
	}
}

// ReconcileWorkerExecutions resolves executions that the Worker no longer
// reports as active after its initial durable outbox replay pass. Completing
// executions are left alone because later output pages may still be arriving
// independently of completion ACKs.
func (db *SQLiteDatabase) ReconcileWorkerExecutions(ctx context.Context, workerID string, active []WorkerExecutionRecord, bootChanged bool, now time.Time) (int64, error) {
	if workerID == "" || now.IsZero() {
		return 0, fmt.Errorf("worker ID and reconciliation time are required")
	}
	activeIDs := make(map[string]struct{}, len(active))
	for _, execution := range active {
		if execution.ExecutionID == "" {
			return 0, fmt.Errorf("active execution ID is required")
		}
		activeIDs[execution.ExecutionID] = struct{}{}
	}

	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()

	rows, err := tx.QueryContext(ctx, `SELECT run_id, status FROM worker_executions
		WHERE worker_id=? AND status IN ('dispatched','accepted','running','completing')`, workerID)
	if err != nil {
		return 0, err
	}
	type staleExecution struct {
		runID  string
		status string
	}
	var stale []staleExecution
	for rows.Next() {
		var item staleExecution
		if err := rows.Scan(&item.runID, &item.status); err != nil {
			rows.Close()
			return 0, err
		}
		// A completing run may still have output chunks awaiting their
		// independent cumulative ACK. Do not turn it terminal prematurely.
		if item.status == "completing" {
			continue
		}
		if item.status == "dispatched" && !bootChanged {
			// On the same process incarnation, an unaccepted dispatch may
			// simply not have reached the Worker yet; it remains retryable.
			continue
		}
		if _, exists := activeIDs[item.runID]; !exists {
			stale = append(stale, item)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	if err := rows.Close(); err != nil {
		return 0, err
	}

	nowMs := now.UTC().UnixMilli()
	for _, item := range stale {
		reason := "worker no longer reports this execution as active"
		if bootChanged {
			reason = "worker process restarted before execution outcome was confirmed"
		}
		if _, err := tx.ExecContext(ctx, `UPDATE worker_executions
			SET status='interrupted', finished_at_ms=?, error=?,
			    completion_status='interrupted',
			    completion_last_output_sequence=last_output_sequence,
			    updated_at_ms=?
			WHERE worker_id=? AND run_id=? AND status=?`,
			nowMs, reason, nowMs, workerID, item.runID, item.status); err != nil {
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return int64(len(stale)), nil
}
