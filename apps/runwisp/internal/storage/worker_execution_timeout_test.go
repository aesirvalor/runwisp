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

func setupExecutionTimeoutTest(t *testing.T) (*SQLiteDatabase, context.Context, time.Time, string) {
	t.Helper()
	db, err := New(":memory:")
	require.NoError(t, err)
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker",
		sha256.Sum256([]byte("token")), now))
	require.NoError(t, db.RegisterWorkerSession(ctx, "worker-1", "credential-1", "session-1",
		"boot-1", "1.0.0", "linux", "amd64", "host", 2, nil, now))
	t.Cleanup(func() { _ = db.Close() })
	return db, ctx, now, "session-1"
}

func createRunningTimeoutTestExecution(t *testing.T, db *SQLiteDatabase, ctx context.Context, runID string, now time.Time, heartbeat *time.Time) {
	t.Helper()
	_, _, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", runID, "task-"+runID, runID, now)
	require.NoError(t, err)
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", runID, "task-"+runID, now))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", runID, "task-"+runID, now))
	if heartbeat != nil {
		require.NoError(t, db.UpdateWorkerExecutionHeartbeat(ctx, "worker-1", runID, *heartbeat))
	}
}

func TestFailStaleWorkerExecutionsUsesLastHeartbeatAndSixHourBoundary(t *testing.T) {
	db, ctx, now, sessionID := setupExecutionTimeoutTest(t)
	staleHeartbeat := now.Add(-6 * time.Hour)
	recentHeartbeat := now.Add(-6*time.Hour + time.Millisecond)
	createRunningTimeoutTestExecution(t, db, ctx, "stale", now, &staleHeartbeat)
	createRunningTimeoutTestExecution(t, db, ctx, "recent", now, &recentHeartbeat)
	createRunningTimeoutTestExecution(t, db, ctx, "no-heartbeat", now, nil)

	failed, err := db.FailStaleWorkerExecutions(ctx, "worker-1", sessionID, now.Add(-6*time.Hour), now)
	require.NoError(t, err)
	require.Len(t, failed, 1)
	require.Equal(t, "stale", failed[0].RunID)
	require.Equal(t, "failed", failed[0].Status)

	stale, err := db.GetWorkerExecution(ctx, "worker-1", "stale")
	require.NoError(t, err)
	require.Equal(t, "failed", stale.Status)
	require.Equal(t, "execution supervisor heartbeat timed out after 6 hours", stale.Error)
	require.NotNil(t, stale.FinishedAt)
	require.Equal(t, "failed", stale.CompletionStatus)

	recent, err := db.GetWorkerExecution(ctx, "worker-1", "recent")
	require.NoError(t, err)
	require.Equal(t, "running", recent.Status)
	withoutHeartbeat, err := db.GetWorkerExecution(ctx, "worker-1", "no-heartbeat")
	require.NoError(t, err)
	require.Equal(t, "running", withoutHeartbeat.Status)

	// The timeout is idempotent and cannot rewrite the terminal failure.
	failed, err = db.FailStaleWorkerExecutions(ctx, "worker-1", sessionID, now.Add(-6*time.Hour), now.Add(time.Minute))
	require.NoError(t, err)
	require.Empty(t, failed)
}

func TestLateExecutionHeartbeatDoesNotReviveStaleRun(t *testing.T) {
	db, ctx, createdAt, sessionID := setupExecutionTimeoutTest(t)
	now := time.Now().UTC()
	staleHeartbeat := now.Add(-workerExecutionHeartbeatTimeout - time.Second)
	createRunningTimeoutTestExecution(t, db, ctx, "late-heartbeat", createdAt, &staleHeartbeat)

	// Receiving a late heartbeat must not move the stale timestamp forward.
	require.NoError(t, db.UpdateWorkerExecutionHeartbeat(ctx, "worker-1", "late-heartbeat", now))
	record, err := db.GetWorkerExecution(ctx, "worker-1", "late-heartbeat")
	require.NoError(t, err)
	require.Equal(t, "running", record.Status)
	require.NotNil(t, record.LastHeartbeatAt)
	require.Equal(t, staleHeartbeat.UnixMilli(), record.LastHeartbeatAt.UnixMilli())

	failed, err := db.FailStaleWorkerExecutions(ctx, "worker-1", sessionID, now.Add(-workerExecutionHeartbeatTimeout), now)
	require.NoError(t, err)
	require.Len(t, failed, 1)
	require.Equal(t, "late-heartbeat", failed[0].RunID)
}

func TestFailStaleWorkerExecutionsRequiresOnlineMatchingSession(t *testing.T) {
	t.Run("offline worker", func(t *testing.T) {
		db, ctx, now, sessionID := setupExecutionTimeoutTest(t)
		heartbeat := now.Add(-7 * time.Hour)
		createRunningTimeoutTestExecution(t, db, ctx, "offline-run", now, &heartbeat)
		require.NoError(t, db.DisconnectWorker(ctx, "worker-1", sessionID, "connection_closed", now))

		failed, err := db.FailStaleWorkerExecutions(ctx, "worker-1", sessionID, now.Add(-6*time.Hour), now)
		require.NoError(t, err)
		require.Empty(t, failed)
		record, err := db.GetWorkerExecution(ctx, "worker-1", "offline-run")
		require.NoError(t, err)
		require.Equal(t, "running", record.Status)
	})

	t.Run("superseded session", func(t *testing.T) {
		db, ctx, now, _ := setupExecutionTimeoutTest(t)
		heartbeat := now.Add(-7 * time.Hour)
		createRunningTimeoutTestExecution(t, db, ctx, "old-session-run", now, &heartbeat)
		failed, err := db.FailStaleWorkerExecutions(ctx, "worker-1", "old-session", now.Add(-6*time.Hour), now)
		require.NoError(t, err)
		require.Empty(t, failed)
		record, err := db.GetWorkerExecution(ctx, "worker-1", "old-session-run")
		require.NoError(t, err)
		require.Equal(t, "running", record.Status)
	})
}
