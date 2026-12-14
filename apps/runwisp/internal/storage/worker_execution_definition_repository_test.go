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

func TestWorkerExecutionDefinitionRepositoryLifecycle(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "backup-host", sha256.Sum256([]byte("token")), now))

	definition := WorkerExecutionDefinition{
		ID: "execution-1", WorkerID: "worker-1", Name: "nightly-backup",
		Cron: "0 2 * * *", Command: "pg_dump app > /backup/app.sql", Enabled: true,
	}
	require.NoError(t, db.CreateWorkerExecutionDefinition(ctx, definition, now))

	got, err := db.GetWorkerExecutionDefinition(ctx, definition.ID)
	require.NoError(t, err)
	require.Equal(t, definition, WorkerExecutionDefinition{
		ID: got.ID, WorkerID: got.WorkerID, Name: got.Name, Cron: got.Cron,
		Command: got.Command, Enabled: got.Enabled,
	})
	require.Equal(t, now, got.CreatedAt)
	require.Equal(t, now, got.UpdatedAt)

	items, err := db.ListWorkerExecutionDefinitions(ctx)
	require.NoError(t, err)
	require.Equal(t, []*WorkerExecutionDefinition{got}, func() []*WorkerExecutionDefinition {
		out := make([]*WorkerExecutionDefinition, len(items))
		for i := range items {
			out[i] = &items[i]
		}
		return out
	}())

	updated := *got
	updated.Name = "nightly-backup-offsite"
	updated.Cron = "30 2 * * *"
	updated.Enabled = false
	updated.WorkerID = "worker-1"
	updateAt := now.Add(time.Hour)
	require.NoError(t, db.UpdateWorkerExecutionDefinition(ctx, updated, updateAt))
	got, err = db.GetWorkerExecutionDefinition(ctx, definition.ID)
	require.NoError(t, err)
	require.Equal(t, updated.Name, got.Name)
	require.Equal(t, updated.Cron, got.Cron)
	require.False(t, got.Enabled)
	require.Equal(t, updateAt, got.UpdatedAt)

	require.NoError(t, db.DeleteWorkerExecutionDefinition(ctx, definition.ID))
	_, err = db.GetWorkerExecutionDefinition(ctx, definition.ID)
	require.ErrorIs(t, err, ErrWorkerExecutionDefinitionNotFound)
	require.ErrorIs(t, db.DeleteWorkerExecutionDefinition(ctx, definition.ID), ErrWorkerExecutionDefinitionNotFound)
	require.ErrorIs(t, db.UpdateWorkerExecutionDefinition(ctx, updated, updateAt), ErrWorkerExecutionDefinitionNotFound)
}

func TestWorkerExecutionDefinitionRequiresRegisteredWorkerAndFields(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()

	definition := WorkerExecutionDefinition{
		ID: "execution-1", WorkerID: "missing-worker", Name: "backup",
		Cron: "0 2 * * *", Command: "echo backup", Enabled: true,
	}
	require.Error(t, db.CreateWorkerExecutionDefinition(ctx, definition, now))
	definition.WorkerID = "worker-1"
	definition.Command = ""
	require.Error(t, db.CreateWorkerExecutionDefinition(ctx, definition, now))
}
