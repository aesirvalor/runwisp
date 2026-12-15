// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"crypto/sha256"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestWorkerExecutionPersistenceAndOutputOrdering(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	rec, created, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", "run-1", "task-1", "backup", now)
	require.NoError(t, err)
	require.True(t, created)
	require.Equal(t, "dispatched", rec.Status)
	require.Nil(t, rec.AcceptedAt)
	_, created, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "run-1", "task-1", "backup", now.Add(time.Second))
	require.NoError(t, err)
	require.False(t, created)
	require.ErrorIs(t, func() error {
		_, _, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", "run-1", "different-task", "backup", now)
		return err
	}(), ErrWorkerExecutionConflict)
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "run-1", "task-1", now.Add(time.Second)))
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "run-1", "task-1", now.Add(2*time.Second)))
	rec, err = db.GetWorkerExecution(ctx, "worker-1", "run-1")
	require.NoError(t, err)
	require.Equal(t, "accepted", rec.Status)
	require.NotNil(t, rec.AcceptedAt)

	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "run-1", "task-1", now.Add(2*time.Second)))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "run-1", "task-1", now.Add(3*time.Second)))
	heartbeatAt := now.Add(3500 * time.Millisecond)
	require.NoError(t, db.UpdateWorkerExecutionHeartbeat(ctx, "worker-1", "run-1", heartbeatAt))
	rec, err = db.GetWorkerExecution(ctx, "worker-1", "run-1")
	require.NoError(t, err)
	require.NotNil(t, rec.LastHeartbeatAt)
	require.Equal(t, heartbeatAt, *rec.LastHeartbeatAt)

	ack, err := db.AppendWorkerExecutionOutput(ctx, "worker-1", "run-1", "task-1",
		WorkerExecutionOutputChunk{Sequence: 0, Stream: "stdout", Data: "hello\n"}, now.Add(4*time.Second))
	require.NoError(t, err)
	require.EqualValues(t, 0, ack)
	ack, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run-1", "task-1",
		WorkerExecutionOutputChunk{Sequence: 0, Stream: "stdout", Data: "hello\n"}, now.Add(5*time.Second))
	require.NoError(t, err)
	require.EqualValues(t, 0, ack)
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run-1", "task-1",
		WorkerExecutionOutputChunk{Sequence: 2, Stream: "stderr", Data: "gap"}, now)
	require.ErrorIs(t, err, ErrWorkerOutputSequenceGap)
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run-1", "task-1",
		WorkerExecutionOutputChunk{Sequence: 0, Stream: "stderr", Data: "conflict"}, now)
	require.ErrorIs(t, err, ErrWorkerOutputConflict)

	exitCode := 0
	require.NoError(t, db.CompleteWorkerExecution(ctx, "worker-1", "run-1", "task-1", "succeeded",
		now.Add(6*time.Second), &exitCode, "", 1))
	rec, err = db.GetWorkerExecution(ctx, "worker-1", "run-1")
	require.NoError(t, err)
	require.Equal(t, "completing", rec.Status)

	ack, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run-1", "task-1",
		WorkerExecutionOutputChunk{Sequence: 1, Stream: "stderr", Data: "done"}, now.Add(7*time.Second))
	require.NoError(t, err)
	require.EqualValues(t, 1, ack)
	rec, err = db.GetWorkerExecution(ctx, "worker-1", "run-1")
	require.NoError(t, err)
	require.Equal(t, "succeeded", rec.Status)
	require.EqualValues(t, 1, rec.LastOutputSequence)
	require.EqualValues(t, 1, rec.CompletionLastOutputSequence)

	chunks, err := db.ListWorkerExecutionOutput(ctx, "worker-1", "run-1", -1, 10)
	require.NoError(t, err)
	require.Equal(t, []WorkerExecutionOutputChunk{
		{Sequence: 0, Stream: "stdout", Data: "hello\n"},
		{Sequence: 1, Stream: "stderr", Data: "done"},
	}, chunks)
	require.NoError(t, db.CompleteWorkerExecution(ctx, "worker-1", "run-1", "task-1", "succeeded",
		now.Add(6*time.Second), &exitCode, "", 1))
	// Delayed heartbeats must not alter a completed execution.
	require.NoError(t, db.UpdateWorkerExecutionHeartbeat(ctx, "worker-1", "run-1", now.Add(8*time.Second)))
	rec, err = db.GetWorkerExecution(ctx, "worker-1", "run-1")
	require.NoError(t, err)
	require.Equal(t, heartbeatAt, *rec.LastHeartbeatAt)
}

func TestWorkerExecutionFailsBeforeDispatchWhenWorkerUnavailable(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))
	_, created, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", "run-offline", "task-1", "backup", now)
	require.NoError(t, err)
	require.True(t, created)

	message := "assigned worker was offline when the schedule fired"
	require.NoError(t, db.FailDispatchedWorkerExecution(ctx, "worker-1", "run-offline", "task-1", message, now.Add(time.Second)))
	require.NoError(t, db.FailDispatchedWorkerExecution(ctx, "worker-1", "run-offline", "task-1", message, now.Add(2*time.Second)))
	rec, err := db.GetWorkerExecution(ctx, "worker-1", "run-offline")
	require.NoError(t, err)
	require.Equal(t, "failed", rec.Status)
	require.Equal(t, message, rec.Error)
	require.NotNil(t, rec.FinishedAt)
	require.ErrorIs(t, db.AcceptWorkerExecution(ctx, "worker-1", "run-offline", "task-1", now.Add(3*time.Second)), ErrWorkerExecutionState)
}

func TestWorkerExecutionRejectsDispatchAndRecordsWorkerRejection(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))
	_, created, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", "run-rejected", "task-1", "backup", now)
	require.NoError(t, err)
	require.True(t, created)

	require.ErrorIs(t, db.StartWorkerExecution(ctx, "worker-1", "run-rejected", "task-1", now), ErrWorkerExecutionState)
	require.ErrorIs(t, db.CompleteWorkerExecution(ctx, "worker-1", "run-rejected", "task-1", "failed", now, nil, "premature", -1), ErrWorkerExecutionState)
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run-rejected", "task-1",
		WorkerExecutionOutputChunk{Sequence: 0, Stream: "stdout", Data: "too early"}, now)
	require.ErrorIs(t, err, ErrWorkerExecutionState)

	require.NoError(t, db.RejectWorkerExecution(ctx, "worker-1", "run-rejected", "task-1", "capacity", "worker is full", now))
	require.NoError(t, db.RejectWorkerExecution(ctx, "worker-1", "run-rejected", "task-1", "capacity", "worker is full", now.Add(time.Second)))
	rec, err := db.GetWorkerExecution(ctx, "worker-1", "run-rejected")
	require.NoError(t, err)
	require.Equal(t, "rejected", rec.Status)
	require.Equal(t, "capacity", rec.RejectionCode)
	require.Equal(t, "worker is full", rec.Error)
	require.NotNil(t, rec.FinishedAt)
	require.ErrorIs(t, db.AcceptWorkerExecution(ctx, "worker-1", "run-rejected", "task-1", now), ErrWorkerExecutionState)
}

func TestWorkerExecutionRejectsInvalidIdentityAndOutput(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "missing", "run", "task", "name", now)
	require.Error(t, err)
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "run", "", "name", now)
	require.Error(t, err)
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "run", "task", "name", now)
	require.NoError(t, err)
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "run", "task", now))
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run", "task",
		WorkerExecutionOutputChunk{Sequence: 0, Stream: "bogus", Data: "x"}, now)
	require.Error(t, err)
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run", "task",
		WorkerExecutionOutputChunk{Sequence: 0, Stream: "stdout", Data: ""}, now)
	require.Error(t, err)
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run", "task",
		WorkerExecutionOutputChunk{Sequence: 0, Stream: "stdout", Data: string(make([]byte, maxWorkerOutputChunkBytes+1))}, now)
	require.Error(t, err)
	_, err = db.GetWorkerExecution(ctx, "worker-1", "missing")
	require.ErrorIs(t, err, ErrWorkerExecutionNotFound)
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run", "task",
		WorkerExecutionOutputChunk{Sequence: 1, Stream: "stdout", Data: "gap"}, now)
	require.True(t, errors.Is(err, ErrWorkerOutputSequenceGap))
}

func TestWorkerExecutionCompletionWaitsForFinalOutput(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))
	_, _, err = db.CreateDispatchedWorkerExecution(ctx, "worker-1", "run-1", "task-1", "task", now)
	require.NoError(t, err)
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "run-1", "task-1", now))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "run-1", "task-1", now))
	require.NoError(t, db.CompleteWorkerExecution(ctx, "worker-1", "run-1", "task-1", "failed", now, nil, "exit 1", 0))
	rec, err := db.GetWorkerExecution(ctx, "worker-1", "run-1")
	require.NoError(t, err)
	require.Equal(t, "completing", rec.Status)
	_, err = db.AppendWorkerExecutionOutput(ctx, "worker-1", "run-1", "task-1",
		WorkerExecutionOutputChunk{Sequence: 0, Stream: "stderr", Data: "failure"}, now)
	require.NoError(t, err)
	rec, err = db.GetWorkerExecution(ctx, "worker-1", "run-1")
	require.NoError(t, err)
	require.Equal(t, "failed", rec.Status)
}

func TestReconcileWorkerExecutionsPreservesSameBootInventory(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	for _, runID := range []string{"still-active", "missing-active", "not-yet-accepted", "output-pending"} {
		_, _, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", runID, "task-1", runID, now)
		require.NoError(t, err)
	}
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "still-active", "task-1", now))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "still-active", "task-1", now))
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "missing-active", "task-1", now))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "missing-active", "task-1", now))
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "output-pending", "task-1", now))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "output-pending", "task-1", now))
	require.NoError(t, db.CompleteWorkerExecution(ctx, "worker-1", "output-pending", "task-1", "succeeded", now, nil, "", 0))

	changed, err := db.ReconcileWorkerExecutions(ctx, "worker-1",
		[]WorkerExecutionRecord{{ExecutionID: "still-active", Status: "running"}},
		false, now.Add(time.Minute))
	require.NoError(t, err)
	require.EqualValues(t, 1, changed)

	stillActive, err := db.GetWorkerExecution(ctx, "worker-1", "still-active")
	require.NoError(t, err)
	require.Equal(t, "running", stillActive.Status)

	missing, err := db.GetWorkerExecution(ctx, "worker-1", "missing-active")
	require.NoError(t, err)
	require.Equal(t, "interrupted", missing.Status)
	require.Contains(t, missing.Error, "no longer reports")

	notAccepted, err := db.GetWorkerExecution(ctx, "worker-1", "not-yet-accepted")
	require.NoError(t, err)
	require.Equal(t, "dispatched", notAccepted.Status)

	outputPending, err := db.GetWorkerExecution(ctx, "worker-1", "output-pending")
	require.NoError(t, err)
	require.Equal(t, "completing", outputPending.Status)
}

func TestReconcileWorkerExecutionsMarksOldBootRunsInterrupted(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	for _, runID := range []string{"accepted-old-boot", "running-old-boot", "dispatched-old-boot", "completed-old-boot"} {
		_, _, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", runID, "task-1", runID, now)
		require.NoError(t, err)
	}
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "accepted-old-boot", "task-1", now))
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "running-old-boot", "task-1", now))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "running-old-boot", "task-1", now))
	require.NoError(t, db.AcceptWorkerExecution(ctx, "worker-1", "completed-old-boot", "task-1", now))
	require.NoError(t, db.StartWorkerExecution(ctx, "worker-1", "completed-old-boot", "task-1", now))
	require.NoError(t, db.CompleteWorkerExecution(ctx, "worker-1", "completed-old-boot", "task-1", "succeeded", now, nil, "", -1))

	changed, err := db.ReconcileWorkerExecutions(ctx, "worker-1", []WorkerExecutionRecord{}, true, now.Add(time.Minute))
	require.NoError(t, err)
	require.EqualValues(t, 3, changed)

	for _, runID := range []string{"accepted-old-boot", "running-old-boot", "dispatched-old-boot"} {
		record, err := db.GetWorkerExecution(ctx, "worker-1", runID)
		require.NoError(t, err)
		require.Equal(t, "interrupted", record.Status)
		require.Contains(t, record.Error, "process restarted")
		require.Equal(t, "interrupted", record.CompletionStatus)
	}
	completed, err := db.GetWorkerExecution(ctx, "worker-1", "completed-old-boot")
	require.NoError(t, err)
	require.Equal(t, "succeeded", completed.Status)
}

func TestListWorkerExecutionsReturnsNewestFirstWithPagination(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))

	for i, runID := range []string{"run-1", "run-2", "run-3"} {
		_, created, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", runID, "task-1", "backup", now.Add(time.Duration(i)*time.Minute))
		require.NoError(t, err)
		require.True(t, created)
	}
	items, err := db.ListWorkerExecutions(ctx, "worker-1", 2, 0)
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, "run-3", items[0].RunID)
	require.Equal(t, "run-2", items[1].RunID)

	items, err = db.ListWorkerExecutions(ctx, "worker-1", 2, 2)
	require.NoError(t, err)
	require.Len(t, items, 1)
	require.Equal(t, "run-1", items[0].RunID)
	require.Error(t, func() error {
		_, err := db.ListWorkerExecutions(ctx, "worker-1", 201, 0)
		return err
	}())
}


func TestListWorkerExecutionsFiltersByDispatchedAtRange(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	base := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), base))

	for i, runID := range []string{"before", "start", "middle", "end"} {
		at := base.Add(time.Duration(i-1) * time.Hour)
		_, created, err := db.CreateDispatchedWorkerExecution(ctx, "worker-1", runID, "task-1", "backup", at)
		require.NoError(t, err)
		require.True(t, created)
	}

	from := base
	to := base.Add(2 * time.Hour)
	items, err := db.ListWorkerExecutionsFiltered(ctx, "worker-1", 10, 0, &from, &to)
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, []string{"middle", "start"}, []string{items[0].RunID, items[1].RunID})

	items, err = db.ListWorkerExecutionsFiltered(ctx, "worker-1", 10, 0, &from, nil)
	require.NoError(t, err)
	require.Len(t, items, 3)
	require.Equal(t, "end", items[0].RunID)

	_, err = db.ListWorkerExecutionsFiltered(ctx, "worker-1", 10, 0, &to, &from)
	require.Error(t, err)
}
