// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	_ "modernc.org/sqlite"
)

func openTestRunStore(t *testing.T) *RunStore {
	t.Helper()
	store, err := OpenRunStore(filepath.Join(t.TempDir(), "worker.db"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func TestAcceptRunIsDurableAndIdempotent(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "worker.db")
	store, err := OpenRunStore(path)
	require.NoError(t, err)

	acceptedAt := time.UnixMilli(1_800_000_000_000).UTC()
	record, created, err := store.AcceptRun(ctx, "run-1", "task-1", "nightly backup", "boot-1", acceptedAt)
	require.NoError(t, err)
	require.True(t, created)
	assert.Equal(t, RunStatusAccepted, record.Status)
	assert.Equal(t, int64(-1), record.LastOutputSequence)
	require.NoError(t, store.Close())

	// Reopening the database preserves the accepted record. A duplicate
	// dispatch returns that record and must not create a second execution.
	store, err = OpenRunStore(path)
	require.NoError(t, err)
	defer store.Close()

	record, created, err = store.AcceptRun(ctx, "run-1", "task-1", "nightly backup", "boot-2", acceptedAt.Add(time.Minute))
	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, "boot-1", record.BootID)
	assert.Equal(t, RunStatusAccepted, record.Status)

	_, _, err = store.AcceptRun(ctx, "run-1", "another-task", "different task", "boot-2", acceptedAt)
	require.ErrorIs(t, err, ErrRunIDConflict)
}

func TestRunStorePersistsAndAcknowledgesOutputInSequence(t *testing.T) {
	ctx := context.Background()
	store := openTestRunStore(t)

	_, created, err := store.AcceptRun(ctx, "run-2", "task-2", "streaming task", "boot-1", time.Now())
	require.NoError(t, err)
	require.True(t, created)
	require.NoError(t, store.MarkRunStarted(ctx, "run-2", time.Now()))

	first, err := store.AppendOutput(ctx, "run-2", "stdout", []byte("hello"))
	require.NoError(t, err)
	second, err := store.AppendOutput(ctx, "run-2", "stderr", []byte("warning"))
	require.NoError(t, err)
	assert.Equal(t, int64(0), first)
	assert.Equal(t, int64(1), second)

	chunks, err := store.ListPendingOutput(ctx, "run-2", 10)
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	assert.Equal(t, int64(0), chunks[0].Sequence)
	assert.Equal(t, "stdout", chunks[0].Stream)
	assert.Equal(t, []byte("hello"), chunks[0].Data)
	assert.Equal(t, int64(1), chunks[1].Sequence)
	assert.Equal(t, "stderr", chunks[1].Stream)

	require.NoError(t, store.AcknowledgeOutput(ctx, "run-2", 0))
	chunks, err = store.ListPendingOutput(ctx, "run-2", 10)
	require.NoError(t, err)
	require.Len(t, chunks, 1)
	assert.Equal(t, int64(1), chunks[0].Sequence)

	require.ErrorIs(t, store.AcknowledgeOutput(ctx, "run-2", 2), ErrOutputSequence)
	require.NoError(t, store.AcknowledgeOutput(ctx, "run-2", 1))
	chunks, err = store.ListPendingOutput(ctx, "run-2", 10)
	require.NoError(t, err)
	assert.Empty(t, chunks)

	exitCode := 0
	require.NoError(t, store.MarkRunCompleted(ctx, "run-2", RunStatusSucceeded, time.Now(), &exitCode, "", 1))
	_, err = store.AppendOutput(ctx, "run-2", "stdout", []byte("too late"))
	require.ErrorIs(t, err, ErrRunNotActive)
}

func TestRecoverAfterRestartInterruptsRunsWithoutReplaying(t *testing.T) {
	ctx := context.Background()
	store := openTestRunStore(t)

	_, _, err := store.AcceptRun(ctx, "run-3", "task-3", "long task", "boot-old", time.Now())
	require.NoError(t, err)
	require.NoError(t, store.MarkRunStarted(ctx, "run-3", time.Now()))
	_, err = store.AppendOutput(ctx, "run-3", "stdout", []byte("partial output"))
	require.NoError(t, err)

	recovered, err := store.RecoverAfterRestart(ctx, time.Now())
	require.NoError(t, err)
	assert.EqualValues(t, 1, recovered)

	record, err := store.GetRun(ctx, "run-3")
	require.NoError(t, err)
	assert.Equal(t, RunStatusInterrupted, record.Status)
	assert.NotNil(t, record.FinishedAt)
	assert.Equal(t, int64(0), record.LastOutputSequence)

	active, err := store.ListActiveRuns(ctx)
	require.NoError(t, err)
	assert.Empty(t, active)

	// A redelivered dispatch with the same RunID returns the interrupted
	// record; it does not transition it back to accepted or execute again.
	duplicate, created, err := store.AcceptRun(ctx, "run-3", "task-3", "long task", "boot-new", time.Now())
	require.NoError(t, err)
	assert.False(t, created)
	assert.Equal(t, RunStatusInterrupted, duplicate.Status)
	assert.Equal(t, "boot-old", duplicate.BootID)
	_, err = store.AppendOutput(ctx, "run-3", "stdout", []byte("must not append"))
	require.ErrorIs(t, err, ErrRunNotActive)
}

func TestRunStoreRejectsCompletionUntilOutputSequenceIsDurable(t *testing.T) {
	ctx := context.Background()
	store := openTestRunStore(t)

	_, _, err := store.AcceptRun(ctx, "run-4", "task-4", "task", "boot-1", time.Now())
	require.NoError(t, err)
	require.NoError(t, store.MarkRunStarted(ctx, "run-4", time.Now()))
	_, err = store.AppendOutput(ctx, "run-4", "stdout", []byte("result"))
	require.NoError(t, err)

	exitCode := 0
	err = store.MarkRunCompleted(ctx, "run-4", RunStatusSucceeded, time.Now(), &exitCode, "", -1)
	require.Error(t, err)
	require.NoError(t, store.MarkRunCompleted(ctx, "run-4", RunStatusSucceeded, time.Now(), &exitCode, "", 0))

	record, err := store.GetRun(ctx, "run-4")
	require.NoError(t, err)
	assert.Equal(t, RunStatusSucceeded, record.Status)
	assert.Equal(t, 0, *record.ExitCode)
	assert.Equal(t, int64(0), record.LastOutputSequence)
}

func TestRunStoreValidatesOutputChunkBounds(t *testing.T) {
	ctx := context.Background()
	store := openTestRunStore(t)
	_, _, err := store.AcceptRun(ctx, "run-5", "task-5", "task", "boot-1", time.Now())
	require.NoError(t, err)

	_, err = store.AppendOutput(ctx, "run-5", "stdin", []byte("bad stream"))
	require.Error(t, err)
	_, err = store.AppendOutput(ctx, "run-5", "stdout", make([]byte, maxOutputChunkBytes+1))
	require.ErrorIs(t, err, ErrOutputSequenceLimit)
}


func TestRunStorePersistsCompletionAcknowledgement(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "worker.db")
	store, err := OpenRunStore(path)
	require.NoError(t, err)

	_, created, err := store.AcceptRun(ctx, "run-completion-ack", "task-ack", "ack test", "boot-1", time.Now())
	require.NoError(t, err)
	require.True(t, created)
	require.NoError(t, store.MarkRunCompleted(ctx, "run-completion-ack", RunStatusSucceeded, time.Now(), nil, "", -1))

	pending, err := store.ListPendingCompletions(ctx)
	require.NoError(t, err)
	require.Len(t, pending, 1)
	require.Equal(t, "run-completion-ack", pending[0].RunID)

	require.ErrorIs(t, store.AcknowledgeCompletion(ctx, "run-completion-ack", "wrong-task"), ErrRunIDConflict)
	require.NoError(t, store.AcknowledgeCompletion(ctx, "run-completion-ack", "task-ack"))
	require.NoError(t, store.AcknowledgeCompletion(ctx, "run-completion-ack", "task-ack"))
	pending, err = store.ListPendingCompletions(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)
	require.NoError(t, store.Close())

	// The acknowledgement survives a Worker process restart.
	store, err = OpenRunStore(path)
	require.NoError(t, err)
	defer store.Close()
	record, err := store.GetRun(ctx, "run-completion-ack")
	require.NoError(t, err)
	require.NotNil(t, record.CompletionAckedAt)
	pending, err = store.ListPendingCompletions(ctx)
	require.NoError(t, err)
	require.Empty(t, pending)
}

func TestRunStoreDoesNotAcknowledgeActiveCompletion(t *testing.T) {
	store := openTestRunStore(t)
	_, _, err := store.AcceptRun(context.Background(), "run-active-ack", "task-active", "active", "boot-1", time.Now())
	require.NoError(t, err)
	require.ErrorIs(t, store.AcknowledgeCompletion(context.Background(), "run-active-ack", "task-active"), ErrRunNotActive)
}


func TestRunStoreMigratesVersionOneDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "worker-v1.db")
	db, err := sql.Open("sqlite", path)
	require.NoError(t, err)
	_, err = db.Exec(`
		CREATE TABLE worker_runs (
			run_id TEXT PRIMARY KEY,
			task_id TEXT NOT NULL,
			task_name TEXT NOT NULL,
			boot_id TEXT NOT NULL,
			status TEXT NOT NULL CHECK (status IN (
				'accepted', 'running', 'succeeded', 'failed',
				'cancelled', 'timed_out', 'interrupted'
			)),
			accepted_at_ms INTEGER NOT NULL,
			started_at_ms INTEGER,
			finished_at_ms INTEGER,
			exit_code INTEGER,
			error TEXT NOT NULL DEFAULT '',
			last_output_sequence INTEGER NOT NULL DEFAULT -1 CHECK (last_output_sequence >= -1),
			last_acked_sequence INTEGER NOT NULL DEFAULT -1 CHECK (last_acked_sequence >= -1)
		);
		CREATE INDEX worker_runs_status_idx ON worker_runs(status);
		CREATE TABLE worker_output (
			run_id TEXT NOT NULL REFERENCES worker_runs(run_id) ON DELETE CASCADE,
			sequence INTEGER NOT NULL CHECK (sequence >= 0),
			stream TEXT NOT NULL CHECK (stream IN ('stdout', 'stderr')),
			data BLOB NOT NULL,
			PRIMARY KEY (run_id, sequence)
		);
		PRAGMA user_version = 1;
	`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	store, err := OpenRunStore(path)
	require.NoError(t, err)
	defer store.Close()

	var version int
	require.NoError(t, store.db.QueryRow("PRAGMA user_version").Scan(&version))
	require.Equal(t, runStoreSchemaVersion, version)
	_, created, err := store.AcceptRun(context.Background(), "migrated-run", "task-1", "migration test", "boot-1", time.Now())
	require.NoError(t, err)
	require.True(t, created)
	require.NoError(t, store.MarkRunCompleted(context.Background(), "migrated-run", RunStatusSucceeded, time.Now(), nil, "", -1))
	require.NoError(t, store.AcknowledgeCompletion(context.Background(), "migrated-run", "task-1"))
}
