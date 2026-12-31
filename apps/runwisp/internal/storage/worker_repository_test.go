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

func TestWorkerCredentialLimitCountsOnlyActiveCredentials(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-limit", "credential-one", "worker", sha256.Sum256([]byte("one")), now))
	require.NoError(t, db.CreateWorkerCredential(ctx, "worker-limit", "credential-two", sha256.Sum256([]byte("two")), now.Add(time.Minute)))

	// A third active credential is rejected.
	require.ErrorIs(t, db.CreateWorkerCredential(ctx, "worker-limit", "credential-three", sha256.Sum256([]byte("three")), now.Add(2*time.Minute)), ErrWorkerCredentialLimit)

	// Revoking one credential frees a slot, even while its history is retained.
	require.NoError(t, db.RevokeWorkerCredential(ctx, "worker-limit", "credential-one", now.Add(3*time.Minute)))
	require.NoError(t, db.CreateWorkerCredential(ctx, "worker-limit", "credential-three", sha256.Sum256([]byte("three")), now.Add(4*time.Minute)))

	items, err := db.ListWorkerCredentials(ctx, "worker-limit")
	require.NoError(t, err)
	require.Len(t, items, 3)
	active := 0
	for _, item := range items {
		if item.RevokedAt == nil {
			active++
		}
	}
	require.Equal(t, 2, active)
}

func TestWorkerCredentialRevocationRetainsTwoNewest(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC)
	require.NoError(t, db.CreateWorker(ctx, "worker-rotate", "credential-one", "worker", sha256.Sum256([]byte("one")), now))
	require.NoError(t, db.CreateWorkerCredential(ctx, "worker-rotate", "credential-two", sha256.Sum256([]byte("two")), now.Add(time.Minute)))
	// Revoke the first credential before creating the third; only two may be active.
	require.NoError(t, db.RevokeWorkerCredential(ctx, "worker-rotate", "credential-one", now.Add(2*time.Minute)))
	require.NoError(t, db.CreateWorkerCredential(ctx, "worker-rotate", "credential-three", sha256.Sum256([]byte("three")), now.Add(3*time.Minute)))
	require.NoError(t, db.RevokeWorkerCredential(ctx, "worker-rotate", "credential-two", now.Add(4*time.Minute)))
	items, err := db.ListWorkerCredentials(ctx, "worker-rotate")
	require.NoError(t, err)
	require.Len(t, items, 3) // one active credential and two revoked records
	require.Equal(t, "credential-three", items[0].ID)
	require.Equal(t, "credential-two", items[1].ID)
	require.NotNil(t, items[1].RevokedAt)
	require.Equal(t, "credential-one", items[2].ID)
	require.NotNil(t, items[2].RevokedAt)

	// Revoking a third credential drops only the oldest revoked record.
	require.NoError(t, db.RevokeWorkerCredential(ctx, "worker-rotate", "credential-three", now.Add(5*time.Minute)))
	items, err = db.ListWorkerCredentials(ctx, "worker-rotate")
	require.NoError(t, err)
	require.Len(t, items, 2)
	require.Equal(t, "credential-three", items[0].ID)
	require.Equal(t, "credential-two", items[1].ID)
	for _, item := range items {
		require.NotNil(t, item.RevokedAt)
	}
}

func TestWorkerCredentialOnlineTracksCurrentSession(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-online", "credential-online", "worker", sha256.Sum256([]byte("online")), now))
	require.NoError(t, db.CreateWorkerCredential(ctx, "worker-online", "credential-idle", sha256.Sum256([]byte("idle")), now.Add(time.Minute)))
	items, err := db.ListWorkerCredentials(ctx, "worker-online")
	require.NoError(t, err)
	require.False(t, items[0].Online)
	require.NoError(t, db.RegisterWorkerSession(ctx, "worker-online", "credential-online", "session-online", "boot", "1", "linux", "amd64", "", 1, nil, now.Add(2*time.Minute)))
	items, err = db.ListWorkerCredentials(ctx, "worker-online")
	require.NoError(t, err)
	for _, item := range items {
		require.Equal(t, item.ID == "credential-online", item.Online)
	}
	require.NoError(t, db.DisconnectWorker(ctx, "worker-online", "session-online", "test", now.Add(3*time.Minute)))
	items, err = db.ListWorkerCredentials(ctx, "worker-online")
	require.NoError(t, err)
	for _, item := range items {
		require.False(t, item.Online)
	}
}

func TestWorkerConnectionHeartbeatUpdatesTimestampOnlyForCurrentSession(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-ping", "credential-ping", "worker", sha256.Sum256([]byte("ping")), now))
	require.NoError(t, db.RegisterWorkerSession(ctx, "worker-ping", "credential-ping", "session-ping", "boot", "1", "linux", "amd64", "", 1, nil, now))

	pingAt := now.Add(15 * time.Second)
	require.NoError(t, db.UpdateWorkerConnectionHeartbeat(ctx, "worker-ping", "credential-ping", "session-ping", pingAt))
	worker, err := db.GetWorker(ctx, "worker-ping")
	require.NoError(t, err)
	require.NotNil(t, worker.LastHeartbeatAt)
	require.True(t, pingAt.Equal(*worker.LastHeartbeatAt))

	require.ErrorIs(t, db.UpdateWorkerConnectionHeartbeat(ctx, "worker-ping", "credential-ping", "old-session", pingAt.Add(time.Second)), ErrWorkerSessionStale)
	require.NoError(t, db.RevokeWorkerCredential(ctx, "worker-ping", "credential-ping", pingAt.Add(2*time.Second)))
	require.ErrorIs(t, db.UpdateWorkerConnectionHeartbeat(ctx, "worker-ping", "credential-ping", "session-ping", pingAt.Add(3*time.Second)), ErrWorkerSessionStale)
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
	require.True(t, now.Add(2*time.Minute).Equal(*items[1].RevokedAt))

	_, err = db.ListWorkerCredentials(ctx, "worker-missing")
	require.ErrorIs(t, err, ErrWorkerNotFound)
}

func TestResetWorkerSessionsClearsPersistedOnlineStatus(t *testing.T) {
	db, err := New(":memory:")
	require.NoError(t, err)
	defer db.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, db.CreateWorker(ctx, "worker-restart", "credential-restart", "worker", sha256.Sum256([]byte("restart")), now))
	require.NoError(t, db.RegisterWorkerSession(ctx, "worker-restart", "credential-restart", "session-restart", "boot", "1", "linux", "amd64", "host", 1, nil, now.Add(time.Second)))

	updated, err := db.ResetWorkerSessions(ctx, now.Add(2*time.Second))
	require.NoError(t, err)
	require.EqualValues(t, 1, updated)

	worker, err := db.GetWorker(ctx, "worker-restart")
	require.NoError(t, err)
	require.Equal(t, "offline", worker.Status)
	require.Equal(t, "", worker.SessionID)
	require.Equal(t, "controller_restart", worker.DisconnectReason)

	credentials, err := db.ListWorkerCredentials(ctx, "worker-restart")
	require.NoError(t, err)
	require.Len(t, credentials, 1)
	require.False(t, credentials[0].Online)
}
