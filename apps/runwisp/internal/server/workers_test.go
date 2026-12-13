// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package server

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/runwisp/runwisp/apps/runwisp/internal/events"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
	"github.com/stretchr/testify/require"
)

func newWorkerTestDB(t *testing.T) *storage.SQLiteDatabase {
	t.Helper()
	db, err := storage.New(":memory:")
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestWorkerManagementCredentialLifecycle(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })

	req := httptest.NewRequest(http.MethodPost, "/api/workers", strings.NewReader(`{"id":"worker-postgresbackup-cluster1","name":"build-host"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)

	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	require.Equal(t, "no-store", w.Header().Get("Cache-Control"))
	var created WorkerCredentialBody
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &created))
	require.Equal(t, "worker-postgresbackup-cluster1", created.WorkerID)
	require.NotEmpty(t, created.CredentialID)
	require.True(t, strings.HasPrefix(created.Token, "rwk_"))

	credential, err := workerDB.AuthenticateWorkerCredential(context.Background(), created.Token)
	require.NoError(t, err)
	require.Equal(t, created.WorkerID, credential.WorkerID)

	req = httptest.NewRequest(http.MethodGet, "/api/workers", nil)
	w = httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var listed WorkersResponseBody
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &listed))
	require.Len(t, listed.Items, 1)
	require.Equal(t, created.WorkerID, listed.Items[0].ID)
	require.Equal(t, "offline", listed.Items[0].Status)

	req = httptest.NewRequest(http.MethodPost, "/api/workers/"+created.WorkerID+"/credentials", nil)
	w = httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var rotated WorkerCredentialBody
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &rotated))
	require.NotEqual(t, created.CredentialID, rotated.CredentialID)
	require.NoError(t, func() error {
		_, err := workerDB.AuthenticateWorkerCredential(context.Background(), rotated.Token)
		return err
	}())

	req = httptest.NewRequest(http.MethodDelete, "/api/workers/"+created.WorkerID+"/credentials/"+rotated.CredentialID, nil)
	w = httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	_, err = workerDB.AuthenticateWorkerCredential(context.Background(), rotated.Token)
	require.ErrorIs(t, err, storage.ErrWorkerCredentialInvalid)
}

func TestWorkerManagementDisabledWithoutOperatorAuth(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) {
		opts.WorkerDB = workerDB
		opts.NoAuth = true
	})
	req := httptest.NewRequest(http.MethodPost, "/api/workers", strings.NewReader(`{"id":"worker-postgresbackup-cluster1","name":"build-host"}`))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
}

func TestWorkerWebSocketRegistrationAndHeartbeat(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	token := "rwk_test_worker_token"
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(context.Background(), "worker-1", "credential-1", "build-host", sha256.Sum256([]byte(token)), now))
	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })

	httpServer := httptest.NewServer(s.router)
	defer httpServer.Close()
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+token)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws", &websocket.DialOptions{
		HTTPHeader: headers, Subprotocols: []string{workerSubprotocol},
	})
	require.NoError(t, err)
	defer conn.CloseNow()
	require.Equal(t, workerSubprotocol, conn.Subprotocol())

	hello, err := json.Marshal(workerprotocol.WorkerHello{
		WorkerID: "worker-1", BootID: "boot-1", Version: "1.0.0", Os: "linux", Arch: "amd64",
		Host: "build-host", Concurrency: 2, Capabilities: []string{"shell"},
	})
	require.NoError(t, err)
	frame, err := json.Marshal(workerprotocol.WorkerEnvelope{Type: "worker:hello", Data: hello})
	require.NoError(t, err)
	require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))

	_, payload, err := conn.Read(ctx)
	require.NoError(t, err)
	var welcomeEnvelope workerprotocol.WorkerEnvelope
	require.NoError(t, json.Unmarshal(payload, &welcomeEnvelope))
	require.Equal(t, "controller:welcome", welcomeEnvelope.Type)
	var welcome workerprotocol.ControllerWelcome
	require.NoError(t, json.Unmarshal(welcomeEnvelope.Data, &welcome))
	require.Equal(t, "worker-1", welcome.WorkerID)
	require.NotEmpty(t, welcome.SessionID)

	heartbeat, err := json.Marshal(workerprotocol.WorkerHeartbeat{
		BootID: "boot-1", SentAtMs: time.Now().UnixMilli(), ActiveCount: 1,
		Capacity: 2, ActiveExecutions: []workerprotocol.WorkerExecutionRef{
			{ExecutionID: "exec-1", Status: "running"},
		},
	})
	require.NoError(t, err)
	frame, err = json.Marshal(workerprotocol.WorkerEnvelope{Type: "worker:heartbeat", Data: heartbeat})
	require.NoError(t, err)
	require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))

	require.Eventually(t, func() bool {
		worker, err := workerDB.GetWorker(context.Background(), "worker-1")
		return err == nil && worker.Status == "online" &&
			worker.InventoryBootID == "boot-1" && worker.ActiveCount == 1 &&
			len(worker.ActiveExecutions) == 1 && worker.ActiveExecutions[0].ExecutionID == "exec-1"
	}, time.Second, 10*time.Millisecond)

	// Revoking the credential invalidates the active session on its next heartbeat.
	require.NoError(t, workerDB.RevokeWorkerCredential(context.Background(), "worker-1", "credential-1", time.Now().UTC()))
	heartbeat, err = json.Marshal(workerprotocol.WorkerHeartbeat{
		BootID: "boot-1", SentAtMs: time.Now().UnixMilli(), ActiveCount: 1,
		Capacity: 2, ActiveExecutions: []workerprotocol.WorkerExecutionRef{
			{ExecutionID: "exec-1", Status: "running"},
		},
	})
	require.NoError(t, err)
	frame, err = json.Marshal(workerprotocol.WorkerEnvelope{Type: "worker:heartbeat", Data: heartbeat})
	require.NoError(t, err)
	require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))
	_, payload, err = conn.Read(ctx)
	require.NoError(t, err)
	var goodbyeEnvelope workerprotocol.WorkerEnvelope
	require.NoError(t, json.Unmarshal(payload, &goodbyeEnvelope))
	require.Equal(t, "controller:goodbye", goodbyeEnvelope.Type)
	var goodbye workerprotocol.ControllerGoodbye
	require.NoError(t, json.Unmarshal(goodbyeEnvelope.Data, &goodbye))
	require.False(t, goodbye.Retry)
	require.Equal(t, "credential_revoked", goodbye.Code)
	// Read the close frame so the WebSocket close handshake completes.
	_, _, _ = conn.Read(ctx)
	require.Eventually(t, func() bool {
		worker, err := workerDB.GetWorker(context.Background(), "worker-1")
		return err == nil && worker.Status == "offline" && worker.DisconnectReason == "credential_revoked"
	}, time.Second, 10*time.Millisecond)
}


func TestUnregisteredWorkerIDIsRejectedAndPublishedToUIEvents(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })

	var rejected events.WorkerConnectionRejectedEvent
	seen := false
	unsubscribe := s.eventBus.Subscribe(events.EventWorkerConnectionRejected, func(event events.Event) {
		rejected = event.Data.(events.WorkerConnectionRejectedEvent)
		seen = true
	})
	defer unsubscribe()

	req := httptest.NewRequest(http.MethodGet, "/api/v1/worker/ws", nil)
	req.Header.Set("X-RunWisp-Worker-ID", "worker-unknown-container")
	req.Header.Set("Sec-WebSocket-Protocol", workerSubprotocol)
	req.Header.Set("Authorization", "Bearer invalid-token")
	w := httptest.NewRecorder()
	s.router.ServeHTTP(w, req)

	require.Equal(t, http.StatusForbidden, w.Code)
	require.True(t, seen)
	require.Equal(t, "worker-unknown-container", rejected.WorkerID)
	require.Equal(t, "unregistered_worker", rejected.Reason)
}
