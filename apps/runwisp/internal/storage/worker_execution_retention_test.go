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
	require.NoError(t, db.FailDispatchedWorkerExecution(ctx, "worker-1", "old-terminal", "task-1", "offline", now.Add(-199*24*time.Hour)))

	// Recent terminal run must remain.
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "recent-terminal", "task-1", "backup", now.Add(-30*24*time.Hour))
	require.NoError(t, err)
	require.NoError(t, db.FailDispatchedWorkerExecution(ctx, "worker-1", "recent-terminal", "task-1", "offline", now))

	// Old non-terminal run must remain, regardless of age.
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "old-active", "task-1", "backup", now.Add(-220*24*time.Hour))
	require.NoError(t, err)

	deleted, err := db.DeleteWorkerExecutionsBefore(ctx, now.Add(-180*24*time.Hour), 10)
	require.NoError(t, err)
	require.EqualValues(t, 1, deleted)
	_, err = db.GetWorkerExecution(ctx, "worker-1", "old-terminal")
	require.ErrorIs(t, err, ErrWorkerExecutionNotFound)
	_, err = db.GetWorkerExecution(ctx, "worker-1", "recent-terminal")
	require.NoError(t, err)
	_, err = db.GetWorkerExecution(ctx, "worker-1", "old-active")
	require.NoError(t, err)
}

func TestDeleteWorkerExecutionsBeforeRequiresBoundedLimit(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	_, err = db.DeleteWorkerExecutionsBefore(context.Background(), time.Now(), 0)
	require.Error(t, err)
}
