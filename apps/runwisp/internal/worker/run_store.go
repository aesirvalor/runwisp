// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	_ "modernc.org/sqlite"
)

const (
	runStoreSchemaVersion = 2
	maxOutputChunkBytes   = 64 * 1024
)

var (
	ErrRunNotFound         = errors.New("worker run not found")
	ErrRunIDConflict       = errors.New("run ID is already associated with another task")
	ErrRunNotActive        = errors.New("worker run is not active")
	ErrOutputSequence      = errors.New("invalid worker output acknowledgement")
	ErrOutputSequenceLimit = errors.New("worker output chunk exceeds 64 KiB")
)

// RunStatus is the durable lifecycle state of a Worker-side execution.
type RunStatus string

const (
	RunStatusAccepted    RunStatus = "accepted"
	RunStatusRunning     RunStatus = "running"
	RunStatusSucceeded   RunStatus = "succeeded"
	RunStatusFailed      RunStatus = "failed"
	RunStatusCancelled   RunStatus = "cancelled"
	RunStatusTimedOut    RunStatus = "timed_out"
	RunStatusInterrupted RunStatus = "interrupted"
)

// RunRecord is the Worker-local durable record for one concrete RunID.
// The script is deliberately not stored: it may contain secrets, and an
// accepted run must never be replayed after a Worker process restart.
type RunRecord struct {
	RunID              string
	TaskID             string
	TaskName           string
	BootID             string
	Status             RunStatus
	AcceptedAt         time.Time
	StartedAt          *time.Time
	FinishedAt         *time.Time
	ExitCode           *int
	Error              string
	LastOutputSequence int64
	LastAckedSequence  int64
	CompletionAckedAt  *time.Time
}

// OutputChunk is a retained stdout/stderr message awaiting Controller ack.
type OutputChunk struct {
	RunID    string
	Sequence int64
	Stream   string
	Data     []byte
}

// RunStore is the Worker-only SQLite database. It is intentionally separate
// from the Controller's storage package and schema.
type RunStore struct {
	db *sql.DB
}

// OpenRunStore opens or creates the Worker-local database.
func OpenRunStore(path string) (*RunStore, error) {
	if path == "" {
		return nil, fmt.Errorf("worker state database path is required")
	}
	if path != ":memory:" {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			return nil, fmt.Errorf("create worker state directory: %w", err)
		}
	}

	db, err := sql.Open("sqlite", path+"?_time_format=sqlite")
	if err != nil {
		return nil, fmt.Errorf("open worker state database: %w", err)
	}
	db.SetMaxOpenConns(1)
	closeOnError := func(err error) (*RunStore, error) {
		_ = db.Close()
		return nil, err
	}

	for _, pragma := range []string{
		"PRAGMA busy_timeout=5000",
		"PRAGMA foreign_keys=ON",
		"PRAGMA journal_mode=WAL",
		"PRAGMA synchronous=FULL",
	} {
		if _, err := db.Exec(pragma); err != nil {
			return closeOnError(fmt.Errorf("configure worker state database (%s): %w", pragma, err))
		}
	}
	if err := migrateRunStore(db); err != nil {
		return closeOnError(fmt.Errorf("migrate worker state database: %w", err))
	}
	if path != ":memory:" {
		// The state directory is private; also restrict the main database file
		// in case the process umask would otherwise create it as world-readable.
		if err := os.Chmod(path, 0o600); err != nil {
			return closeOnError(fmt.Errorf("secure worker state database permissions: %w", err))
		}
	}
	return &RunStore{db: db}, nil
}

func migrateRunStore(db *sql.DB) error {
	var version int
	if err := db.QueryRow("PRAGMA user_version").Scan(&version); err != nil {
		return err
	}
	if version > runStoreSchemaVersion {
		return fmt.Errorf("worker state schema version %d is newer than this binary supports (max %d)", version, runStoreSchemaVersion)
	}
	if version == runStoreSchemaVersion {
		return nil
	}
	tx, err := db.Begin()
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	switch version {
	case 0:
		_, err = tx.Exec(`
			CREATE TABLE worker_runs (
				run_id TEXT PRIMARY KEY, task_id TEXT NOT NULL, task_name TEXT NOT NULL, boot_id TEXT NOT NULL,
				status TEXT NOT NULL CHECK (status IN ('accepted','running','succeeded','failed','cancelled','timed_out','interrupted')),
				accepted_at_ms INTEGER NOT NULL, started_at_ms INTEGER, finished_at_ms INTEGER, exit_code INTEGER,
				error TEXT NOT NULL DEFAULT '',
				last_output_sequence INTEGER NOT NULL DEFAULT -1 CHECK (last_output_sequence >= -1),
				last_acked_sequence INTEGER NOT NULL DEFAULT -1 CHECK (last_acked_sequence >= -1),
				completion_acked_at_ms INTEGER
			);
			CREATE INDEX worker_runs_status_idx ON worker_runs(status);
			CREATE TABLE worker_output (
				run_id TEXT NOT NULL REFERENCES worker_runs(run_id) ON DELETE CASCADE,
				sequence INTEGER NOT NULL CHECK (sequence >= 0),
				stream TEXT NOT NULL CHECK (stream IN ('stdout','stderr')), data BLOB NOT NULL,
				PRIMARY KEY (run_id, sequence)
			);
			PRAGMA user_version = 2;
		`)
	case 1:
		_, err = tx.Exec(`ALTER TABLE worker_runs ADD COLUMN completion_acked_at_ms INTEGER; PRAGMA user_version = 2;`)
	default:
		return fmt.Errorf("unsupported worker state schema version %d", version)
	}
	if err != nil {
		return err
	}
	return tx.Commit()
}

// AcceptRun durably records a dispatch before the Worker sends
// execution:accepted. A duplicate RunID is idempotent and never creates a
// second execution. The returned bool is true only for a newly inserted run.
func (s *RunStore) AcceptRun(ctx context.Context, runID, taskID, taskName, bootID string, acceptedAt time.Time) (RunRecord, bool, error) {
	if runID == "" || taskID == "" || taskName == "" || bootID == "" || acceptedAt.IsZero() {
		return RunRecord{}, false, fmt.Errorf("run ID, task ID, task name, boot ID, and acceptance time are required")
	}
	result, err := s.db.ExecContext(ctx, `
		INSERT INTO worker_runs (run_id, task_id, task_name, boot_id, status, accepted_at_ms)
		VALUES (?, ?, ?, ?, 'accepted', ?)
		ON CONFLICT(run_id) DO NOTHING
	`, runID, taskID, taskName, bootID, acceptedAt.UTC().UnixMilli())
	if err != nil {
		return RunRecord{}, false, err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return RunRecord{}, false, err
	}
	record, err := s.GetRun(ctx, runID)
	if err != nil {
		return RunRecord{}, false, err
	}
	if record.TaskID != taskID {
		return RunRecord{}, false, ErrRunIDConflict
	}
	return *record, inserted == 1, nil
}

// MarkRunStarted changes an accepted run to running. Repeating the same
// transition is harmless; terminal runs cannot be restarted.
func (s *RunStore) MarkRunStarted(ctx context.Context, runID string, startedAt time.Time) error {
	if startedAt.IsZero() {
		return fmt.Errorf("run start time is required")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE worker_runs SET status='running', started_at_ms=?
		WHERE run_id=? AND status='accepted'
	`, startedAt.UTC().UnixMilli(), runID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 1 {
		return nil
	}
	record, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if record.Status == RunStatusRunning {
		return nil
	}
	return ErrRunNotActive
}

// MarkRunCompleted persists a terminal result only after the process output
// readers have finished. lastOutputSequence must match the durable output log.
func (s *RunStore) MarkRunCompleted(ctx context.Context, runID string, status RunStatus, finishedAt time.Time, exitCode *int, message string, lastOutputSequence int64) error {
	if !isTerminalRunStatus(status) || finishedAt.IsZero() || lastOutputSequence < -1 {
		return fmt.Errorf("invalid worker run completion")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE worker_runs SET status=?, finished_at_ms=?, exit_code=?, error=?
		WHERE run_id=? AND status IN ('accepted', 'running') AND last_output_sequence=?
	`, string(status), finishedAt.UTC().UnixMilli(), exitCode, message, runID, lastOutputSequence)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 1 {
		return nil
	}
	record, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if record.Status == status && record.LastOutputSequence == lastOutputSequence {
		return nil
	}
	if record.Status != RunStatusAccepted && record.Status != RunStatusRunning {
		return ErrRunNotActive
	}
	return fmt.Errorf("completion output sequence %d does not match durable sequence %d", lastOutputSequence, record.LastOutputSequence)
}

func isTerminalRunStatus(status RunStatus) bool {
	switch status {
	case RunStatusSucceeded, RunStatusFailed, RunStatusCancelled, RunStatusTimedOut, RunStatusInterrupted:
		return true
	default:
		return false
	}
}

// AppendOutput atomically allocates the next per-run sequence and persists the
// chunk before it can be sent to the Controller. Concurrent stdout/stderr
// readers are serialized by SQLite, yielding one ordered sequence per run.
func (s *RunStore) AppendOutput(ctx context.Context, runID, stream string, data []byte) (int64, error) {
	if stream != "stdout" && stream != "stderr" {
		return 0, fmt.Errorf("output stream must be stdout or stderr")
	}
	if len(data) == 0 {
		return 0, fmt.Errorf("output chunk must not be empty")
	}
	if len(data) > maxOutputChunkBytes {
		return 0, ErrOutputSequenceLimit
	}

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback() }()
	var status string
	var lastSequence int64
	if err := tx.QueryRowContext(ctx, "SELECT status, last_output_sequence FROM worker_runs WHERE run_id=?", runID).Scan(&status, &lastSequence); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return 0, ErrRunNotFound
		}
		return 0, err
	}
	if status != string(RunStatusAccepted) && status != string(RunStatusRunning) {
		return 0, ErrRunNotActive
	}
	sequence := lastSequence + 1
	if _, err := tx.ExecContext(ctx, "INSERT INTO worker_output (run_id, sequence, stream, data) VALUES (?, ?, ?, ?)", runID, sequence, stream, data); err != nil {
		return 0, err
	}
	if _, err := tx.ExecContext(ctx, "UPDATE worker_runs SET last_output_sequence=? WHERE run_id=?", sequence, runID); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return sequence, nil
}

// ListPendingOutput returns retained chunks after the Controller's last
// cumulative acknowledgement, in sequence order.
func (s *RunStore) ListPendingOutput(ctx context.Context, runID string, limit int) ([]OutputChunk, error) {
	if limit < 1 {
		return nil, fmt.Errorf("output chunk limit must be positive")
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT o.run_id, o.sequence, o.stream, o.data
		FROM worker_output o
		JOIN worker_runs r ON r.run_id=o.run_id
		WHERE o.run_id=? AND o.sequence > r.last_acked_sequence
		ORDER BY o.sequence
		LIMIT ?
	`, runID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	chunks := make([]OutputChunk, 0)
	for rows.Next() {
		var chunk OutputChunk
		if err := rows.Scan(&chunk.RunID, &chunk.Sequence, &chunk.Stream, &chunk.Data); err != nil {
			return nil, err
		}
		chunks = append(chunks, chunk)
	}
	return chunks, rows.Err()
}

// AcknowledgeOutput advances the cumulative Controller acknowledgement and
// deletes only chunks known to have been durably stored by the Controller.
func (s *RunStore) AcknowledgeOutput(ctx context.Context, runID string, throughSequence int64) error {
	if throughSequence < -1 {
		return ErrOutputSequence
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var lastSequence int64
	if err := tx.QueryRowContext(ctx, "SELECT last_output_sequence FROM worker_runs WHERE run_id=?", runID).Scan(&lastSequence); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrRunNotFound
		}
		return err
	}
	if throughSequence > lastSequence {
		return ErrOutputSequence
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE worker_runs SET last_acked_sequence=MAX(last_acked_sequence, ?) WHERE run_id=?
	`, throughSequence, runID); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM worker_output WHERE run_id=? AND sequence <=
			(SELECT last_acked_sequence FROM worker_runs WHERE run_id=?)
	`, runID, runID); err != nil {
		return err
	}
	return tx.Commit()
}

// AcknowledgeCompletion records that the Controller durably stored this terminal result.
// Repeated acknowledgements are idempotent.
func (s *RunStore) AcknowledgeCompletion(ctx context.Context, runID, taskID string) error {
	if runID == "" || taskID == "" {
		return fmt.Errorf("run ID and task ID are required")
	}
	result, err := s.db.ExecContext(ctx, `UPDATE worker_runs SET completion_acked_at_ms=COALESCE(completion_acked_at_ms, ?)
		WHERE run_id=? AND task_id=? AND status IN ('succeeded','failed','cancelled','timed_out','interrupted')`,
		time.Now().UTC().UnixMilli(), runID, taskID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 1 {
		return nil
	}
	record, err := s.GetRun(ctx, runID)
	if err != nil {
		return err
	}
	if record.TaskID != taskID {
		return ErrRunIDConflict
	}
	if !isTerminalRunStatus(record.Status) {
		return ErrRunNotActive
	}
	return nil
}

// ListPendingCompletions returns terminal results not yet acknowledged by the Controller.
func (s *RunStore) ListPendingCompletions(ctx context.Context) ([]RunRecord, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT run_id FROM worker_runs
		WHERE status IN ('succeeded','failed','cancelled','timed_out','interrupted')
		AND finished_at_ms IS NOT NULL AND completion_acked_at_ms IS NULL
		ORDER BY finished_at_ms, run_id`)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	records := make([]RunRecord, 0, len(ids))
	for _, id := range ids {
		record, err := s.GetRun(ctx, id)
		if err != nil {
			return nil, err
		}
		records = append(records, *record)
	}
	return records, nil
}

// GetRun returns one durable Worker run by its stable RunID.
func (s *RunStore) GetRun(ctx context.Context, runID string) (*RunRecord, error) {
	var record RunRecord
	var acceptedAt int64
	var startedAt, finishedAt, completionAckedAt sql.NullInt64
	var exitCode sql.NullInt64
	err := s.db.QueryRowContext(ctx, `
		SELECT run_id, task_id, task_name, boot_id, status, accepted_at_ms,
		       started_at_ms, finished_at_ms, exit_code, error,
		       last_output_sequence, last_acked_sequence, completion_acked_at_ms
		FROM worker_runs WHERE run_id=?
	`, runID).Scan(
		&record.RunID, &record.TaskID, &record.TaskName, &record.BootID,
		&record.Status, &acceptedAt, &startedAt, &finishedAt, &exitCode,
		&record.Error, &record.LastOutputSequence, &record.LastAckedSequence, &completionAckedAt,
	)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrRunNotFound
	}
	if err != nil {
		return nil, err
	}
	record.AcceptedAt = time.UnixMilli(acceptedAt).UTC()
	if startedAt.Valid {
		value := time.UnixMilli(startedAt.Int64).UTC()
		record.StartedAt = &value
	}
	if finishedAt.Valid {
		value := time.UnixMilli(finishedAt.Int64).UTC()
		record.FinishedAt = &value
	}
	if exitCode.Valid {
		value := int(exitCode.Int64)
		record.ExitCode = &value
	}
	if completionAckedAt.Valid {
		value := time.UnixMilli(completionAckedAt.Int64).UTC()
		record.CompletionAckedAt = &value
	}
	return &record, nil
}

// ListActiveRuns returns accepted/running runs for heartbeat inventory.
func (s *RunStore) ListActiveRuns(ctx context.Context) ([]RunRecord, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT run_id FROM worker_runs WHERE status IN ('accepted', 'running')
		ORDER BY accepted_at_ms, run_id
	`)
	if err != nil {
		return nil, err
	}
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	records := make([]RunRecord, 0, len(ids))
	for _, id := range ids {
		record, err := s.GetRun(ctx, id)
		if err != nil {
			return nil, err
		}
		records = append(records, *record)
	}
	return records, nil
}

// ListRunsWithPendingOutput returns run IDs that still have unacknowledged
// output, allowing a reconnecting session to replay the durable outbox.
func (s *RunStore) ListRunsWithPendingOutput(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT DISTINCT o.run_id
		FROM worker_output o
		JOIN worker_runs r ON r.run_id=o.run_id
		WHERE o.sequence > r.last_acked_sequence
		ORDER BY o.run_id
	`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// RecoverAfterRestart marks every accepted/running run from the previous
// Worker process as interrupted. It never returns a run to an executable
// state. The records and unacknowledged output remain available for reporting.
func (s *RunStore) RecoverAfterRestart(ctx context.Context, now time.Time) (int64, error) {
	if now.IsZero() {
		return 0, fmt.Errorf("recovery time is required")
	}
	result, err := s.db.ExecContext(ctx, `
		UPDATE worker_runs
		SET status='interrupted', finished_at_ms=?,
		    error=CASE WHEN error='' THEN 'worker restarted while execution was active' ELSE error END
		WHERE status IN ('accepted', 'running')
	`, now.UTC().UnixMilli())
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// Close releases the Worker-local SQLite database.
func (s *RunStore) Close() error {
	if s == nil || s.db == nil {
		return nil
	}
	return s.db.Close()
}
