// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWorkerExecutionQueuePersistsAcrossDatabaseReopen(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "runwisp.db")
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

	db, err := New(path)
	require.NoError(t, err)
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	manual := QueuedWorkerExecution{
		RunID: "manual-run", WorkerID: "worker-1", TaskID: "backup-db",
		TaskName: "Database backup", Command: "echo safe-command",
		RunKind: "manual", QueuedAt: now,
	}
	require.NoError(t, db.EnqueueWorkerExecution(ctx, manual))

	expires := now.Add(time.Hour)
	scheduled := QueuedWorkerExecution{
		RunID: "scheduled-run", WorkerID: "worker-1", TaskID: "backup-files",
		TaskName: "Files backup", Command: "echo scheduled",
		RunKind: "scheduled", QueuedAt: now.Add(time.Second), ExpiresAt: &expires,
	}
	require.NoError(t, db.EnqueueWorkerExecution(ctx, scheduled))
	require.NoError(t, db.Close())

	db, err = New(path)
	require.NoError(t, err)
	defer db.Close()

	items, err := db.ListQueuedWorkerExecutions(ctx, "worker-1")
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, "manual-run", items[0].RunID)
	require.Equal(t, "echo safe-command", items[0].Command)
	require.Nil(t, items[0].ExpiresAt)
	require.Equal(t, "scheduled-run", items[1].RunID)
	require.Equal(t, expires, *items[1].ExpiresAt)
}

func TestWorkerExecutionQueueEnforcesTaskExclusivityAndRunKindExpiry(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	manual := QueuedWorkerExecution{
		RunID: "manual-1", WorkerID: "worker-1", TaskID: "task-1",
		TaskName: "task", Command: "echo x", RunKind: "manual", QueuedAt: now,
	}
	require.NoError(t, db.EnqueueWorkerExecution(ctx, manual))
	duplicate := manual
	duplicate.RunID = "manual-2"
	require.ErrorIs(t, db.EnqueueWorkerExecution(ctx, duplicate), ErrWorkerExecutionAlreadyQueued)

	withExpiry := manual
	withExpiry.RunID = "manual-expiry"
	expiry := now.Add(time.Hour)
	withExpiry.ExpiresAt = &expiry
	require.Error(t, db.EnqueueWorkerExecution(ctx, withExpiry))

	scheduledWithoutExpiry := manual
	scheduledWithoutExpiry.RunID = "scheduled-no-expiry"
	scheduledWithoutExpiry.RunKind = "scheduled"
	require.Error(t, db.EnqueueWorkerExecution(ctx, scheduledWithoutExpiry))

	require.NoError(t, db.CancelQueuedWorkerExecution(ctx, "worker-1", "manual-1"))
	require.ErrorIs(t, db.CancelQueuedWorkerExecution(ctx, "worker-1", "manual-1"), ErrQueuedWorkerExecutionNotFound)
	require.ErrorIs(t, db.EnqueueWorkerExecution(ctx, QueuedWorkerExecution{
		RunID: "missing-worker", WorkerID: "missing", TaskID: "task",
		TaskName: "task", Command: "echo", RunKind: "manual", QueuedAt: now,
	}), ErrWorkerNotFound)
}

func TestWorkerExecutionQueueExpiresOnlyScheduledRuns(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	manual := QueuedWorkerExecution{
		RunID: "manual", WorkerID: "worker-1", TaskID: "manual-task",
		TaskName: "manual", Command: "echo manual", RunKind: "manual", QueuedAt: now,
	}
	expires := now.Add(time.Minute)
	scheduled := QueuedWorkerExecution{
		RunID: "scheduled", WorkerID: "worker-1", TaskID: "scheduled-task",
		TaskName: "scheduled", Command: "echo scheduled", RunKind: "scheduled",
		QueuedAt: now, ExpiresAt: &expires,
	}
	require.NoError(t, db.EnqueueWorkerExecution(ctx, manual))
	require.NoError(t, db.EnqueueWorkerExecution(ctx, scheduled))

	expired, err := db.ExpireQueuedWorkerExecutions(ctx, "worker-1", expires)
	require.NoError(t, err)
	require.Len(t, expired, 1)
	require.Equal(t, "scheduled", expired[0].RunID)

	remaining, err := db.ListQueuedWorkerExecutions(ctx, "worker-1")
	require.NoError(t, err)
	require.Len(t, remaining, 1)
	require.Equal(t, "manual", remaining[0].RunID)

	claimed, err := db.ClaimQueuedWorkerExecution(ctx, "worker-1", expires.Add(time.Second))
	require.NoError(t, err)
	require.NotNil(t, claimed)
	require.Equal(t, "manual", claimed.RunID)
	claimed, err = db.ClaimQueuedWorkerExecution(ctx, "worker-1", expires.Add(time.Second))
	require.NoError(t, err)
	require.Nil(t, claimed)
}

func TestWorkerExecutionQueueRejectsActiveTask(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "active-run", "task-1", "task", now)
	require.NoError(t, err)
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "active-run", "task-1", now))

	queued := QueuedWorkerExecution{
		RunID: "queued-run", WorkerID: "worker-1", TaskID: "task-1",
		TaskName: "task", Command: "echo queued", RunKind: "manual", QueuedAt: now,
	}
	require.True(t, errors.Is(db.EnqueueWorkerExecution(ctx, queued), ErrWorkerExecutionAlreadyActive))
}
