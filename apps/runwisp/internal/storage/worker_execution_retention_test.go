// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"crypto/sha256"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDeleteWorkerExecutionsBeforeDeletesOnlyOldTerminalRunsAndCascadesOutput(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	// Old terminal run with output: both the metadata and output must be removed.
	_, created, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", "old-terminal", "task-1", "backup", now.Add(-200*24*time.Hour))
	require.NoError(t, err)
	require.True(t, created)
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "old-terminal", "task-1", now.Add(-199*24*time.Hour)))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "old-terminal", "task-1", now.Add(-199*24*time.Hour)))
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "old-terminal", "task-1", WorkerExecutionOutputChunk{Sequence: 0, Stream: "stdout", Data: "old output"}, now.Add(-199*24*time.Hour))
	require.NoError(t, err)
	require.NoError(t, db.CompleteWorkerExecution(ctx, "worker-1", "old-terminal", "task-1", "succeeded", now.Add(-199*24*time.Hour), nil, "", 0))

	// Recent terminal run must remain.
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "recent-terminal", "task-1", "backup", now.Add(-30*24*time.Hour))
	require.NoError(t, err)
	require.NoError(t, db.FailDispatchedWorkerExecution(ctx, "worker-1", "recent-terminal", "task-1", "offline", now))

	// Old non-terminal run must remain, regardless of age.
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "old-active", "task-1", "backup", now.Add(-220*24*time.Hour))
	require.NoError(t, err)

	// An old execution whose completion is waiting for its final output
	// sequence is not terminal and must not be removed.
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "old-completing", "task-1", "backup", now.Add(-220*24*time.Hour))
	require.NoError(t, err)
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "old-completing", "task-1", now.Add(-219*24*time.Hour)))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "old-completing", "task-1", now.Add(-219*24*time.Hour)))
	require.NoError(t, db.CompleteWorkerExecution(ctx, "worker-1", "old-completing", "task-1", "succeeded", now.Add(-219*24*time.Hour), nil, "", 2))

	deleted, err := db.DeleteWorkerExecutionsBefore(ctx, now.Add(-180*24*time.Hour), 10)
	require.NoError(t, err)
	require.EqualValues(t, 1, deleted)
	_, err = db.GetWorkerExecution(ctx, "worker-1", "old-terminal")
	require.ErrorIs(t, err, ErrWorkerExecutionNotFound)
	var outputRows int
	require.NoError(t, db.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM worker_execution_output WHERE run_id = ?", "old-terminal").Scan(&outputRows))
	require.Zero(t, outputRows)
	_, err = db.GetWorkerExecution(ctx, "worker-1", "recent-terminal")
	require.NoError(t, err)
	_, err = db.GetWorkerExecution(ctx, "worker-1", "old-active")
	require.NoError(t, err)
	completing, err := db.GetWorkerExecution(ctx, "worker-1", "old-completing")
	require.NoError(t, err)
	require.Equal(t, "completing", completing.Status)
}

func TestDeleteWorkerExecutionsBeforeRequiresBoundedLimit(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	_, err = db.DeleteWorkerExecutionsBefore(context.Background(), time.Now(), 0)
	require.Error(t, err)
}
