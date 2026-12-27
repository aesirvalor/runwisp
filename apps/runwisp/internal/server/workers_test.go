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


func TestWorkerManagementUnavailableWithoutRepository(t *testing.T) {
	s, _, _, _ := setupServer(t)

	req := httptest.NewRequest(http.MethodGet, "/api/workers", nil)
	w := httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)

	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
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

	// The original and rotated credentials are both active, so a third is rejected.
	req = httptest.NewRequest(http.MethodPost, "/api/workers/"+created.WorkerID+"/credentials", nil)
	w = httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())

	req = httptest.NewRequest(http.MethodDelete, "/api/workers/"+created.WorkerID+"/credentials/"+rotated.CredentialID, nil)
	w = httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	_, err = workerDB.AuthenticateWorkerCredential(context.Background(), rotated.Token)
	require.ErrorIs(t, err, storage.ErrWorkerCredentialInvalid)

	// Revoking one credential frees a slot for another credential.
	req = httptest.NewRequest(http.MethodPost, "/api/workers/"+created.WorkerID+"/credentials", nil)
	w = httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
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

	ready, err := json.Marshal(workerprotocol.WorkerSessionReady{
		BootID: "boot-1", SentAtMs: time.Now().UnixMilli(), ActiveCount: 1,
		Capacity: 2, ActiveExecutions: []workerprotocol.WorkerExecutionRef{
			{ExecutionID: "exec-1", Status: "running"},
		},
	})
	require.NoError(t, err)
	frame, err = json.Marshal(workerprotocol.WorkerEnvelope{Type: "worker:session:ready", Data: ready})
	require.NoError(t, err)
	require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))

	require.Eventually(t, func() bool {
		worker, err := workerDB.GetWorker(context.Background(), "worker-1")
		return err == nil && worker.Status == "online" &&
			worker.InventoryBootID == "boot-1" && worker.ActiveCount == 1 &&
			len(worker.ActiveExecutions) == 1 && worker.ActiveExecutions[0].ExecutionID == "exec-1"
	}, time.Second, 10*time.Millisecond)

	// Session inventory is sent once, after the Worker has replayed its durable
	// execution lifecycle and output outboxes. Transport liveness is maintained
	// independently with WebSocket Ping/Pong frames.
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


func TestWorkerExecutionLifecycleMessagesPersistBeforeOutputAck(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	token := "rwk_execution_lifecycle_token"
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(context.Background(), "worker-1", "credential-1", "build-host", sha256.Sum256([]byte(token)), now))
	_, created, err := workerDB.CreateDispatchedWorkerExecution(context.Background(), "worker-1", "run-1", "task-1", "backup", now)
	require.NoError(t, err)
	require.True(t, created)

	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })
	httpServer := httptest.NewServer(s.router)
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+token)
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws", &websocket.DialOptions{
		HTTPHeader: headers, Subprotocols: []string{workerSubprotocol},
	})
	require.NoError(t, err)
	defer conn.CloseNow()

	send := func(messageType string, payload any) {
		t.Helper()
		data, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		frame, marshalErr := json.Marshal(workerprotocol.WorkerEnvelope{Type: messageType, Data: data})
		require.NoError(t, marshalErr)
		require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))
	}
	readEnvelope := func() workerprotocol.WorkerEnvelope {
		t.Helper()
		_, payload, readErr := conn.Read(ctx)
		require.NoError(t, readErr)
		var envelope workerprotocol.WorkerEnvelope
		require.NoError(t, json.Unmarshal(payload, &envelope))
		return envelope
	}

	send("worker:hello", workerprotocol.WorkerHello{
		WorkerID: "worker-1", BootID: "boot-1", Version: "1.0.0", Os: "linux", Arch: "amd64",
		Host: "build-host", Concurrency: 2, Capabilities: []string{},
	})
	require.Equal(t, "controller:welcome", readEnvelope().Type)

	send("execution:accepted", workerprotocol.WorkerExecutionAccepted{
		RunID: "run-1", TaskID: "task-1", AcceptedAtMs: now.Add(time.Second).UnixMilli(),
	})
	require.Eventually(t, func() bool {
		rec, getErr := workerDB.GetWorkerExecution(context.Background(), "worker-1", "run-1")
		return getErr == nil && rec.Status == "accepted" && rec.AcceptedAt != nil
	}, time.Second, 10*time.Millisecond)

	send("execution:started", workerprotocol.WorkerExecutionStarted{
		RunID: "run-1", TaskID: "task-1", StartedAtMs: now.Add(2 * time.Second).UnixMilli(),
	})
	require.Eventually(t, func() bool {
		rec, getErr := workerDB.GetWorkerExecution(context.Background(), "worker-1", "run-1")
		return getErr == nil && rec.Status == "running" && rec.StartedAt != nil
	}, time.Second, 10*time.Millisecond)

	send("execution:output", workerprotocol.WorkerExecutionOutput{
		RunID: "run-1", Sequence: 0, Stream: workerprotocol.StreamStdout, Data: "backup started\n",
	})
	ack := readEnvelope()
	require.Equal(t, "execution:output:ack", ack.Type)
	var outputAck workerprotocol.WorkerExecutionOutputAck
	require.NoError(t, json.Unmarshal(ack.Data, &outputAck))
	require.Equal(t, "run-1", outputAck.RunID)
	require.EqualValues(t, 0, outputAck.Sequence)

	chunks, err := workerDB.ListWorkerExecutionOutput(context.Background(), "worker-1", "run-1", -1, 10)
	require.NoError(t, err)
	require.Equal(t, []storage.WorkerExecutionOutputChunk{{Sequence: 0, Stream: "stdout", Data: "backup started\n"}}, chunks)

	send("execution:completed", workerprotocol.WorkerExecutionCompleted{
		RunID: "run-1", TaskID: "task-1", FinishedAtMs: now.Add(3 * time.Second).UnixMilli(),
		Status: workerprotocol.StatusSucceeded, LastOutputSequence: 0,
	})
	completionAck := readEnvelope()
	require.Equal(t, "execution:completed:ack", completionAck.Type)
	var completedAck workerprotocol.WorkerExecutionCompletedAck
	require.NoError(t, json.Unmarshal(completionAck.Data, &completedAck))
	require.Equal(t, "run-1", completedAck.RunID)
	require.Equal(t, "task-1", completedAck.TaskID)
	require.Eventually(t, func() bool {
		rec, getErr := workerDB.GetWorkerExecution(context.Background(), "worker-1", "run-1")
		return getErr == nil && rec.Status == "succeeded" && rec.FinishedAt != nil
	}, time.Second, 10*time.Millisecond)
}


// Completion metadata is acknowledged independently from output delivery. The
// Worker may discard the completion outbox entry while output chunks remain
// retained and are delivered/retried using their own cumulative ACK.
func TestWorkerCompletionAckIsIndependentOfOutstandingOutput(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	token := "rwk_completion_output_independent"
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(context.Background(), "worker-1", "credential-1", "build-host", sha256.Sum256([]byte(token)), now))
	_, created, err := workerDB.CreateDispatchedWorkerExecution(context.Background(), "worker-1", "run-independent", "task-1", "backup", now)
	require.NoError(t, err)
	require.True(t, created)

	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })
	httpServer := httptest.NewServer(s.router)
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+token)
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws", &websocket.DialOptions{
		HTTPHeader: headers, Subprotocols: []string{workerSubprotocol},
	})
	require.NoError(t, err)
	defer conn.CloseNow()

	send := func(messageType string, payload any) {
		t.Helper()
		data, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		frame, marshalErr := json.Marshal(workerprotocol.WorkerEnvelope{Type: messageType, Data: data})
		require.NoError(t, marshalErr)
		require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))
	}
	readEnvelope := func() workerprotocol.WorkerEnvelope {
		t.Helper()
		_, payload, readErr := conn.Read(ctx)
		require.NoError(t, readErr)
		var envelope workerprotocol.WorkerEnvelope
		require.NoError(t, json.Unmarshal(payload, &envelope))
		return envelope
	}

	send("worker:hello", workerprotocol.WorkerHello{
		WorkerID: "worker-1", BootID: "boot-1", Version: "1.0.0", Os: "linux", Arch: "amd64",
		Host: "build-host", Concurrency: 2, Capabilities: []string{},
	})
	require.Equal(t, "controller:welcome", readEnvelope().Type)

	// Completion is valid only after the Controller has observed acceptance
	// and start for this dispatched run.
	send("execution:accepted", workerprotocol.WorkerExecutionAccepted{
		RunID: "run-independent", TaskID: "task-1", AcceptedAtMs: now.UnixMilli(),
	})
	send("execution:started", workerprotocol.WorkerExecutionStarted{
		RunID: "run-independent", TaskID: "task-1", StartedAtMs: now.Add(500 * time.Millisecond).UnixMilli(),
	})

	completion := workerprotocol.WorkerExecutionCompleted{
		RunID: "run-independent", TaskID: "task-1", FinishedAtMs: now.Add(time.Second).UnixMilli(),
		Status: workerprotocol.StatusSucceeded, LastOutputSequence: 1,
	}
	send("execution:completed", completion)
	completionAck := readEnvelope()
	require.Equal(t, "execution:completed:ack", completionAck.Type)

	record, err := workerDB.GetWorkerExecution(context.Background(), "worker-1", "run-independent")
	require.NoError(t, err)
	require.Equal(t, "completing", record.Status)
	require.Equal(t, int64(-1), record.LastOutputSequence)

	for sequence, content := range []string{"first chunk", "second chunk"} {
		send("execution:output", workerprotocol.WorkerExecutionOutput{
			RunID: "run-independent", Sequence: int64(sequence),
			Stream: workerprotocol.StreamStdout, Data: content,
		})
		outputAck := readEnvelope()
		require.Equal(t, "execution:output:ack", outputAck.Type)
		var ack workerprotocol.WorkerExecutionOutputAck
		require.NoError(t, json.Unmarshal(outputAck.Data, &ack))
		require.Equal(t, int64(sequence), ack.Sequence)
	}

	record, err = workerDB.GetWorkerExecution(context.Background(), "worker-1", "run-independent")
	require.NoError(t, err)
	require.Equal(t, "succeeded", record.Status)
	require.Equal(t, int64(1), record.LastOutputSequence)

	// If the completion ACK was lost on the previous connection, replaying
	// the same completion is idempotent and produces another ACK.
	send("execution:completed", completion)
	require.Equal(t, "execution:completed:ack", readEnvelope().Type)
}


func TestWorkerReconnectWithNewBootMarksUnreportedExecutionsInterrupted(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	token := "rwk_worker_restart_reconcile"
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(ctx, "worker-1", "credential-1", "build-host", sha256.Sum256([]byte(token)), now))
	require.NoError(t, workerDB.RegisterWorkerSession(ctx, "worker-1", "credential-1", "old-session", "boot-old",
		"1.0.0", "linux", "amd64", "build-host", 2, []string{}, now))
	require.NoError(t, workerDB.DisconnectWorker(ctx, "worker-1", "old-session", "connection_closed", now.Add(time.Second)))

	_, created, err := workerDB.CreateDispatchedWorkerExecution(ctx, "worker-1", "run-old-boot", "task-1", "backup", now)
	require.NoError(t, err)
	require.True(t, created)
	require.NoError(t, workerDB.AcceptWorkerExecution(ctx, "worker-1", "run-old-boot", "task-1", now))
	require.NoError(t, workerDB.StartWorkerExecution(ctx, "worker-1", "run-old-boot", "task-1", now))

	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })
	httpServer := httptest.NewServer(s.router)
	defer httpServer.Close()

	sessionCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+token)
	conn, _, err := websocket.Dial(sessionCtx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws", &websocket.DialOptions{
		HTTPHeader: headers, Subprotocols: []string{workerSubprotocol},
	})
	require.NoError(t, err)
	defer conn.CloseNow()

	send := func(messageType string, payload any) {
		t.Helper()
		data, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		frame, marshalErr := json.Marshal(workerprotocol.WorkerEnvelope{Type: messageType, Data: data})
		require.NoError(t, marshalErr)
		require.NoError(t, conn.Write(sessionCtx, websocket.MessageText, frame))
	}
	send("worker:hello", workerprotocol.WorkerHello{
		WorkerID: "worker-1", BootID: "boot-new", Version: "1.0.0", Os: "linux", Arch: "amd64",
		Host: "build-host", Concurrency: 2, Capabilities: []string{},
	})

	_, payload, err := conn.Read(sessionCtx)
	require.NoError(t, err)
	var welcome workerprotocol.WorkerEnvelope
	require.NoError(t, json.Unmarshal(payload, &welcome))
	require.Equal(t, "controller:welcome", welcome.Type)

	ready := workerprotocol.WorkerSessionReady{
		BootID: "boot-new", SentAtMs: time.Now().UnixMilli(),
		ActiveCount: 0, Capacity: 2, ActiveExecutions: []workerprotocol.WorkerExecutionRef{},
	}
	// The Worker sends this one-time inventory only after replaying its durable
	// outboxes. The Controller reconciles old-boot runs at this barrier.
	send("worker:session:ready", ready)
	require.Eventually(t, func() bool {
		record, getErr := workerDB.GetWorkerExecution(ctx, "worker-1", "run-old-boot")
		return getErr == nil && record.Status == "interrupted"
	}, time.Second, 10*time.Millisecond)

	record, err := workerDB.GetWorkerExecution(ctx, "worker-1", "run-old-boot")
	require.NoError(t, err)
	require.Contains(t, record.Error, "process restarted")
}


func TestWorkerCompletionReplayCanRecoverLostAcceptanceAndStart(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	token := "rwk_worker_completion_replay_lifecycle"
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(ctx, "worker-1", "credential-1", "build-host", sha256.Sum256([]byte(token)), now))
	require.NoError(t, workerDB.RegisterWorkerSession(ctx, "worker-1", "credential-1", "old-session", "boot-old",
		"1.0.0", "linux", "amd64", "build-host", 2, []string{}, now))
	require.NoError(t, workerDB.DisconnectWorker(ctx, "worker-1", "old-session", "connection_closed", now.Add(time.Second)))
	_, created, err := workerDB.CreateDispatchedWorkerExecution(ctx, "worker-1", "run-replayed", "task-1", "backup", now)
	require.NoError(t, err)
	require.True(t, created)

	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })
	httpServer := httptest.NewServer(s.router)
	defer httpServer.Close()

	sessionCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+token)
	conn, _, err := websocket.Dial(sessionCtx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws", &websocket.DialOptions{
		HTTPHeader: headers, Subprotocols: []string{workerSubprotocol},
	})
	require.NoError(t, err)
	defer conn.CloseNow()

	send := func(messageType string, payload any) {
		t.Helper()
		data, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		frame, marshalErr := json.Marshal(workerprotocol.WorkerEnvelope{Type: messageType, Data: data})
		require.NoError(t, marshalErr)
		require.NoError(t, conn.Write(sessionCtx, websocket.MessageText, frame))
	}
	readType := func(want string) {
		t.Helper()
		_, payload, readErr := conn.Read(sessionCtx)
		require.NoError(t, readErr)
		var envelope workerprotocol.WorkerEnvelope
		require.NoError(t, json.Unmarshal(payload, &envelope))
		require.Equal(t, want, envelope.Type)
	}

	send("worker:hello", workerprotocol.WorkerHello{
		WorkerID: "worker-1", BootID: "boot-new", Version: "1.0.0", Os: "linux", Arch: "amd64",
		Host: "build-host", Concurrency: 2, Capabilities: []string{},
	})
	readType("controller:welcome")

	// The previous Worker accepted and ran this dispatch, but its lifecycle
	// frames were lost. Its durable terminal replay must restore ordering.
	send("execution:accepted", workerprotocol.WorkerExecutionAccepted{
		RunID: "run-replayed", TaskID: "task-1", AcceptedAtMs: now.Add(2 * time.Second).UnixMilli(),
	})
	send("execution:started", workerprotocol.WorkerExecutionStarted{
		RunID: "run-replayed", TaskID: "task-1", StartedAtMs: now.Add(3 * time.Second).UnixMilli(),
	})
	send("execution:completed", workerprotocol.WorkerExecutionCompleted{
		RunID: "run-replayed", TaskID: "task-1", FinishedAtMs: now.Add(4 * time.Second).UnixMilli(),
		Status: workerprotocol.StatusInterrupted, LastOutputSequence: -1,
	})
	readType("execution:completed:ack")

	heartbeat := workerprotocol.WorkerHeartbeat{
		BootID: "boot-new", SentAtMs: time.Now().UnixMilli(),
		ActiveCount: 0, Capacity: 2, ActiveExecutions: []workerprotocol.WorkerExecutionRef{},
	}
	send("worker:heartbeat", heartbeat)
	send("worker:heartbeat", heartbeat)

	require.Eventually(t, func() bool {
		record, getErr := workerDB.GetWorkerExecution(ctx, "worker-1", "run-replayed")
		return getErr == nil && record.Status == "interrupted"
	}, time.Second, 10*time.Millisecond)
	record, err := workerDB.GetWorkerExecution(ctx, "worker-1", "run-replayed")
	require.NoError(t, err)
	require.Equal(t, "interrupted", record.Status)
	require.NotContains(t, record.Error, "process restarted")
}


func TestRevokingActiveWorkerCredentialClosesItsSession(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	token := "rwk_active_session_revoke"
	now := time.Now().UTC()
	const credentialID = "01ARZ3NDEKTSV4RRFFQ69G5FAV"
	require.NoError(t, workerDB.CreateWorker(context.Background(), "worker-revoke", credentialID, "worker", sha256.Sum256([]byte(token)), now))

	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })
	httpServer := httptest.NewServer(s.router)
	defer httpServer.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+token)
	conn, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws", &websocket.DialOptions{
		HTTPHeader: headers, Subprotocols: []string{workerSubprotocol},
	})
	require.NoError(t, err)
	defer conn.CloseNow()

	hello, err := json.Marshal(workerprotocol.WorkerHello{
		WorkerID: "worker-revoke", BootID: "boot-revoke", Version: "1.0.0", Os: "linux", Arch: "amd64",
		Host: "worker", Concurrency: 1, Capabilities: []string{},
	})
	require.NoError(t, err)
	frame, err := json.Marshal(workerprotocol.WorkerEnvelope{Type: "worker:hello", Data: hello})
	require.NoError(t, err)
	require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))
	_, payload, err := conn.Read(ctx)
	require.NoError(t, err)
	var welcome workerprotocol.WorkerEnvelope
	require.NoError(t, json.Unmarshal(payload, &welcome))
	require.Equal(t, "controller:welcome", welcome.Type)

	req := httptest.NewRequest(http.MethodDelete, "/api/workers/worker-revoke/credentials/"+credentialID, nil)
	w := httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())

	_, _, err = conn.Read(ctx)
	require.Error(t, err, "revoking the credential must close its active WebSocket session")
	require.Eventually(t, func() bool {
		worker, getErr := workerDB.GetWorker(context.Background(), "worker-revoke")
		return getErr == nil && worker.Status == "offline"
	}, time.Second, 10*time.Millisecond)
}


func TestGetWorkerManagementAPI(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(context.Background(), "worker-detail", "01ARZ3NDEKTSV4RRFFQ69G5FAV", "detail worker", sha256.Sum256([]byte("detail-token")), now))
	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })

	req := httptest.NewRequest(http.MethodGet, "/api/workers/worker-detail", nil)
	w := httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	var result WorkerResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.Equal(t, "worker-detail", result.ID)
	require.Equal(t, "detail worker", result.Name)
	require.Equal(t, "offline", result.Status)
	require.NotContains(t, w.Body.String(), "detail-token")
	require.NotContains(t, w.Body.String(), "tokenHash")

	req = httptest.NewRequest(http.MethodGet, "/api/workers/worker-missing", nil)
	w = httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
}

func TestWorkerAPIUsesLiveSessionAsOnlineSourceOfTruth(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(ctx, "worker-live", "credential-live", "live worker", sha256.Sum256([]byte("live-token")), now))
	require.NoError(t, workerDB.RegisterWorkerSession(ctx, "worker-live", "credential-live", "session-live", "boot", "1", "linux", "amd64", "host", 1, nil, now))

	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })
	getWorker := func() WorkerResponse {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/workers/worker-live", nil)
		w := httptest.NewRecorder()
		addAuth(req, s)
		s.router.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var result WorkerResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		return result
	}
	getCredentialOnline := func() bool {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, "/api/workers/worker-live/credentials", nil)
		w := httptest.NewRecorder()
		addAuth(req, s)
		s.router.ServeHTTP(w, req)
		require.Equal(t, http.StatusOK, w.Code, w.Body.String())
		var result WorkerCredentialsResponse
		require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
		require.Len(t, result.Items, 1)
		return result.Items[0].Online
	}

	// SQLite says online, but without a live in-memory socket the API must say offline.
	require.Equal(t, "offline", getWorker().Status)
	require.False(t, getCredentialOnline())

	s.setWorkerSession("worker-live", "session-live", "credential-live", nil, 1)
	session := s.workerSession("worker-live")
	require.NotNil(t, session)
	pingAt := now.Add(15 * time.Second)
	session.markHeartbeat(pingAt)

	online := getWorker()
	require.Equal(t, "online", online.Status)
	require.NotNil(t, online.LastHeartbeatAt)
	require.True(t, pingAt.Equal(*online.LastHeartbeatAt))
	require.True(t, getCredentialOnline())

	s.removeWorkerSession("worker-live", "session-live")
	require.Equal(t, "offline", getWorker().Status)
	require.False(t, getCredentialOnline())
}

func TestListWorkerCredentialsManagementAPI(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	now := time.Now().UTC()
	firstToken, secondToken := "example-worker-token-one", "example-worker-token-two"
	require.NoError(t, workerDB.CreateWorker(context.Background(), "worker-credentials", "01ARZ3NDEKTSV4RRFFQ69G5FAV", "credential worker", sha256.Sum256([]byte(firstToken)), now))
	require.NoError(t, workerDB.CreateWorkerCredential(context.Background(), "worker-credentials", "01ARZ3NDEKTSV4RRFFQ69G5FAW", sha256.Sum256([]byte(secondToken)), now.Add(time.Minute)))
	_, err := workerDB.AuthenticateWorkerCredential(context.Background(), firstToken)
	require.NoError(t, err)
	require.NoError(t, workerDB.RevokeWorkerCredential(context.Background(), "worker-credentials", "01ARZ3NDEKTSV4RRFFQ69G5FAV", now.Add(2*time.Minute)))

	s, _, _, _ := setupServerWithOpts(t, func(opts *Options) { opts.WorkerDB = workerDB })
	req := httptest.NewRequest(http.MethodGet, "/api/workers/worker-credentials/credentials", nil)
	w := httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())

	var result WorkerCredentialsResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &result))
	require.Len(t, result.Items, 2)
	require.Equal(t, "01ARZ3NDEKTSV4RRFFQ69G5FAW", result.Items[0].ID)
	require.Nil(t, result.Items[0].LastUsedAt)
	require.Nil(t, result.Items[0].RevokedAt)
	require.Equal(t, "01ARZ3NDEKTSV4RRFFQ69G5FAV", result.Items[1].ID)
	require.NotNil(t, result.Items[1].LastUsedAt)
	require.NotNil(t, result.Items[1].RevokedAt)
	require.NotContains(t, w.Body.String(), firstToken)
	require.NotContains(t, w.Body.String(), secondToken)
	require.NotContains(t, w.Body.String(), "tokenHash")

	req = httptest.NewRequest(http.MethodGet, "/api/workers/worker-missing/credentials", nil)
	w = httptest.NewRecorder()
	addAuth(req, s)
	s.router.ServeHTTP(w, req)
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
}
