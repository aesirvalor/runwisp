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

func TestWorkerCredentialLifecycle(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	token := "rwk_test_secret"
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "build-host", sha256.Sum256([]byte(token)), now))

	credential, err := db.AuthenticateWorkerCredential(ctx, token)
	require.NoError(t, err)
	require.Equal(t, "worker-1", credential.WorkerID)
	require.Equal(t, "credential-1", credential.ID)

	_, err = db.AuthenticateWorkerCredential(ctx, "unknown")
	require.ErrorIs(t, err, ErrWorkerCredentialInvalid)

	require.NoError(t, db.RevokeWorkerCredential(ctx, credential.WorkerID, credential.ID, now.Add(time.Minute)))
	_, err = db.AuthenticateWorkerCredential(ctx, token)
	require.ErrorIs(t, err, ErrWorkerCredentialInvalid)
	require.ErrorIs(t, db.RevokeWorkerCredential(ctx, credential.WorkerID, credential.ID, now.Add(2*time.Minute)), ErrNotFound)
}

func TestWorkerSessionRegistrationHeartbeatAndTimeout(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "build-host", sha256.Sum256([]byte("token")), now))

	require.NoError(t, db.RegisterWorkerSession(ctx, "worker-1", "credential-1", "session-1", "boot-1", "1.2.3", "linux", "amd64", "build-host", 4, []string{"shell"}, now))
	// A second connection with the same registered identity must not replace
	// the currently active session.
	require.ErrorIs(t, db.RegisterWorkerSession(ctx, "worker-1", "credential-1", "session-duplicate", "boot-duplicate", "1.2.3", "linux", "amd64", "build-host", 4, []string{"shell"}, now.Add(500*time.Millisecond)), ErrWorkerSessionActive)
	executions := []WorkerExecutionRecord{{ExecutionID: "exec-1", Status: "running"}}
	require.NoError(t, db.UpdateWorkerHeartbeat(ctx, "worker-1", "credential-1", "session-1", "boot-1", 1, 4, executions, now.Add(time.Second)))

	worker, err := db.GetWorker(ctx, "worker-1")
	require.NoError(t, err)
	require.Equal(t, "online", worker.Status)
	require.Equal(t, "boot-1", worker.BootID)
	require.Equal(t, 1, worker.ActiveCount)
	require.Equal(t, executions, worker.ActiveExecutions)
	require.Equal(t, []string{"shell"}, worker.Capabilities)

	// A reconnect is allowed only after the previous session is offline.
	require.NoError(t, db.DisconnectWorker(ctx, "worker-1", "session-1", "worker_restart", now.Add(1500*time.Millisecond)))
	require.NoError(t, db.RegisterWorkerSession(ctx, "worker-1", "credential-1", "session-2", "boot-2", "1.2.3", "linux", "amd64", "build-host", 2, nil, now.Add(2*time.Second)))
	worker, err = db.GetWorker(ctx, "worker-1")
	require.NoError(t, err)
	// The new session has boot-2, but its persisted inventory is still the
	// last complete snapshot from boot-1 until boot-2 sends its first heartbeat.
	require.Equal(t, "boot-2", worker.BootID)
	require.Equal(t, "boot-1", worker.InventoryBootID)
	require.Equal(t, executions, worker.ActiveExecutions)
	require.Equal(t, 1, worker.ActiveCount)

	require.ErrorIs(t, db.UpdateWorkerHeartbeat(ctx, "worker-1", "credential-1", "session-1", "boot-1", 0, 4, nil, now.Add(3*time.Second)), ErrWorkerSessionStale)
	require.ErrorIs(t, db.DisconnectWorker(ctx, "worker-1", "session-1", "closed", now.Add(3*time.Second)), ErrWorkerSessionStale)
	require.NoError(t, db.UpdateWorkerHeartbeat(ctx, "worker-1", "credential-1", "session-2", "boot-2", 0, 2, nil, now.Add(3*time.Second)))
	worker, err = db.GetWorker(ctx, "worker-1")
	require.NoError(t, err)
	require.Equal(t, "boot-2", worker.InventoryBootID)
	require.Empty(t, worker.ActiveExecutions)

	changed, err := db.MarkWorkerOfflineIfHeartbeatExpired(ctx, "worker-1", "session-2", now.Add(4*time.Second), now.Add(5*time.Second))
	require.True(t, changed)
	worker, err = db.GetWorker(ctx, "worker-1")
	require.NoError(t, err)
	require.Equal(t, "offline", worker.Status)
	require.Equal(t, "heartbeat_timeout", worker.DisconnectReason)

	changed, err = db.MarkWorkerOfflineIfHeartbeatExpired(ctx, "worker-1", "session-2", now.Add(6*time.Second), now.Add(7*time.Second))
	require.NoError(t, err)
	require.False(t, changed)
}

func TestWorkerRegistrationRejectsInvalidMetadataAndMissingIdentity(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now()
	require.Error(t, db.RegisterWorkerSession(ctx, "missing", "missing-credential", "session", "boot", "1", "linux", "amd64", "", 1, nil, now))
	require.Error(t, db.RegisterWorkerSession(ctx, "missing", "missing-credential", "session", "boot", "1", "linux", "amd64", "", 0, nil, now))
	require.ErrorIs(t, db.RegisterWorkerSession(ctx, "missing", "missing-credential", "session", "boot", "1", "linux", "amd64", "", 1, nil, now), ErrWorkerNotFound)

	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte("token")), now))
	err = db.UpdateWorkerHeartbeat(ctx, "worker-1", "credential-1", "not-current", "boot", 0, 1, nil, now)
	require.True(t, errors.Is(err, ErrWorkerSessionStale))
}

func TestRevokedCredentialCannotKeepWorkerSessionAlive(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	token := "rwk_session_token"
	require.NoError(t, db.CreateWorker(ctx, "worker-1", "credential-1", "worker", sha256.Sum256([]byte(token)), now))
	require.NoError(t, db.RegisterWorkerSession(ctx, "worker-1", "credential-1", "session-1", "boot-1", "1", "linux", "amd64", "", 1, nil, now))
	require.NoError(t, db.RevokeWorkerCredential(ctx, "worker-1", "credential-1", now.Add(time.Second)))
	err = db.UpdateWorkerHeartbeat(ctx, "worker-1", "credential-1", "session-1", "boot-1", 0, 1, nil, now.Add(2*time.Second))
	require.ErrorIs(t, err, ErrWorkerCredentialInvalid)
}

func TestListWorkersReturnsEmptySlice(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	workers, err := db.ListWorkers(context.Background())
	require.NoError(t, err)
	require.Empty(t, workers)
}

func TestListWorkerCredentialsReturnsAuditMetadataOnly(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	token1, token2 := "rwk_first_secret", "rwk_second_secret"
	require.NoError(t, db.CreateWorker(ctx, "worker-audit", "credential-first", "audit worker", sha256.Sum256([]byte(token1)), now))
	require.NoError(t, db.CreateWorkerCredential(ctx, "worker-audit", "credential-second", sha256.Sum256([]byte(token2)), now.Add(time.Minute)))
	_, err = db.AuthenticateWorkerCredential(ctx, token1)
	require.NoError(t, err)
	require.NoError(t, db.RevokeWorkerCredential(ctx, "worker-audit", "credential-first", now.Add(2*time.Minute)))

	items, err := db.ListWorkerCredentials(ctx, "worker-audit")
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, "credential-second", items[0].ID)
	require.Nil(t, items[0].LastUsedAt)
	require.Nil(t, items[0].RevokedAt)
	require.Equal(t, "credential-first", items[1].ID)
	require.NotNil(t, items[1].LastUsedAt)
	require.NotNil(t, items[1].RevokedAt)
	require.Equal(t, now, *items[1].LastUsedAt)
	require.Equal(t, now.Add(2*time.Minute), *items[1].RevokedAt)

	_, err = db.ListWorkerCredentials(ctx, "worker-missing")
	require.ErrorIs(t, err, ErrWorkerNotFound)
}
