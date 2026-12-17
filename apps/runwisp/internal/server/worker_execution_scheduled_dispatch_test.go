// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package server

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
	"github.com/stretchr/testify/require"
)

// TestWorkerScheduledDispatchEndToEnd verifies that a real shared-scheduler
// firing creates a run and dispatches it to the assigned authenticated Worker
// session over the production WebSocket handler.
func TestWorkerScheduledDispatchEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	// Reuse the production shared scheduler and registered test Worker. The
	// short fixed interval avoids waiting for a wall-clock cron boundary.
	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)
	workerDB := srv.workerDB
	httpServer := httptest.NewServer(srv.router)
	defer httpServer.Close()

	headers := make(http.Header)
	headers.Set("Authorization", "Bearer token")
	conn, _, err := websocket.Dial(ctx,
		"ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws",
		&websocket.DialOptions{HTTPHeader: headers, Subprotocols: []string{workerSubprotocol}},
	)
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
		WorkerID: "worker-1", BootID: "boot-scheduled", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "build-host",
		Concurrency: 2, Capabilities: []string{"shell"},
	})
	welcome := readEnvelope()
	require.Equal(t, "controller:welcome", welcome.Type)

	// Register only after the Worker is online so the first schedule tick
	// cannot be mistaken for an offline-Worker failure.
	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Scheduled backup","cron":"@every 1s","command":"echo scheduled-backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())
	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))

	// The next message must be produced by the cron callback, not by Run Now.
	dispatch := readEnvelope()
	require.Equal(t, "execution:dispatch", dispatch.Type)
	var command workerprotocol.WorkerExecutionDispatch
	require.NoError(t, json.Unmarshal(dispatch.Data, &command))
	require.NotEmpty(t, command.RunID)
	require.Equal(t, definition.ID, command.TaskID)
	require.Equal(t, "Scheduled backup", command.TaskName)
	require.Equal(t, "echo scheduled-backup", command.Script)

	record, err := workerDB.GetWorkerExecution(ctx, "worker-1", command.RunID)
	require.NoError(t, err)
	require.Equal(t, definition.ID, record.TaskID)
	require.Equal(t, "dispatched", record.Status)
	require.Equal(t, "Scheduled backup", record.TaskName)
}


// TestWorkerScheduledDispatchLeavesCapacityAdmissionToWorker verifies that
// the Controller dispatches scheduled work even when the Worker reports a
// full inventory; the Worker itself decides whether to accept or reject it.
func TestWorkerScheduledDispatchLeavesCapacityAdmissionToWorker(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)
	workerDB := srv.workerDB
	httpServer := httptest.NewServer(srv.router)
	defer httpServer.Close()

	headers := make(http.Header)
	headers.Set("Authorization", "Bearer token")
	conn, _, err := websocket.Dial(ctx,
		"ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws",
		&websocket.DialOptions{HTTPHeader: headers, Subprotocols: []string{workerSubprotocol}},
	)
	require.NoError(t, err)
	defer conn.CloseNow()

	send := func(messageType string, payload any) {
		t.Helper()
		data, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		frame, marshalErr := json.Marshal(workerprotocol.WorkerEnvelope{
			Type: messageType, Data: data,
		})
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
		WorkerID: "worker-1", BootID: "boot-at-capacity", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "build-host",
		Concurrency: 1, Capabilities: []string{"shell"},
	})
	require.Equal(t, "controller:welcome", readEnvelope().Type)

	// Report one already-running execution, filling the only available slot.
	send("worker:session:ready", workerprotocol.WorkerSessionReady{
		BootID: "boot-at-capacity",
		SentAtMs:    time.Now().UnixMilli(),
		ActiveCount: 1,
		Capacity: 1,
		ActiveExecutions: []workerprotocol.WorkerExecutionRef{
			{ExecutionID: "already-running", Status: "running"},
		},
	})

	// Wait until the Controller has reconciled the session inventory.
	require.Eventually(t, func() bool {
		session := srv.workerSession("worker-1")
		if session == nil {
			return false
		}
		session.capacityMu.Lock()
		defer session.capacityMu.Unlock()
		return session.activeCount == 1 && session.capacity == 1
	}, time.Second, 10*time.Millisecond)

	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Scheduled backup","cron":"@every 1s","command":"echo scheduled-backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())

	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))

	// The Controller sends the occurrence. The Worker is responsible for
	// rejecting it with worker_busy if its own active count is at capacity.
	dispatch := readEnvelope()
	require.Equal(t, "execution:dispatch", dispatch.Type)
	var command workerprotocol.WorkerExecutionDispatch
	require.NoError(t, json.Unmarshal(dispatch.Data, &command))
	require.Equal(t, workerprotocol.DispatchOriginScheduled, command.Origin)

	record, err := workerDB.GetWorkerExecution(ctx, "worker-1", command.RunID)
	require.NoError(t, err)
	require.Equal(t, definition.ID, record.TaskID)
	require.Equal(t, "dispatched", record.Status)
}



func TestWorkerManualRunNowDispatchesImmediatelyAtCapacity(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)
	httpServer := httptest.NewServer(srv.router)
	defer httpServer.Close()

	headers := make(http.Header)
	headers.Set("Authorization", "Bearer token")
	conn, _, err := websocket.Dial(ctx,
		"ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws",
		&websocket.DialOptions{
			HTTPHeader: headers,
			Subprotocols: []string{workerSubprotocol},
		},
	)
	require.NoError(t, err)
	defer conn.CloseNow()

	send := func(messageType string, payload any) {
		t.Helper()
		data, marshalErr := json.Marshal(payload)
		require.NoError(t, marshalErr)
		frame, marshalErr := json.Marshal(workerprotocol.WorkerEnvelope{
			Type: messageType,
			Data: data,
		})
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
		WorkerID: "worker-1",
		BootID: "boot-manual-capacity",
		Version: "1.0.0",
		Os: "linux",
		Arch: "amd64",
		Host: "build-host",
		Concurrency: 1,
		Capabilities: []string{"shell"},
	})
	require.Equal(t, "controller:welcome", readEnvelope().Type)

	send("worker:session:ready", workerprotocol.WorkerSessionReady{
		BootID: "boot-manual-capacity",
		SentAtMs: time.Now().UnixMilli(),
		ActiveCount: 1,
		Capacity: 1,
		ActiveExecutions: []workerprotocol.WorkerExecutionRef{
			{ExecutionID: "already-running", Status: "running"},
		},
	})

	require.Eventually(t, func() bool {
		session := srv.workerSession("worker-1")
		if session == nil {
			return false
		}
		session.capacityMu.Lock()
		defer session.capacityMu.Unlock()
		return session.activeCount == 1 && session.capacity == 1
	}, time.Second, 10*time.Millisecond)

	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Manual backup","cron":"0 2 * * *","command":"echo manual-backup","enabled":false}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())

	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))

	response := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions/"+definition.ID+"/run", "")
	require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())

	var result WorkerExecutionRunNowOutput
	require.NoError(t, json.Unmarshal(response.Body.Bytes(), &result.Body))
	require.Equal(t, "dispatched", result.Body.Status)
	require.Equal(t, definition.ID, result.Body.ExecutionID)
	require.NotEmpty(t, result.Body.RunID)

	dispatch := readEnvelope()
	require.Equal(t, "execution:dispatch", dispatch.Type)

	var command workerprotocol.WorkerExecutionDispatch
	require.NoError(t, json.Unmarshal(dispatch.Data, &command))
	require.Equal(t, result.Body.RunID, command.RunID)
	require.Equal(t, workerprotocol.DispatchOriginManual, command.Origin)
	require.Equal(t, definition.ID, command.TaskID)
	require.Equal(t, "echo manual-backup", command.Script)
}


// TestWorkerScheduledDispatchUsesUpdatedDefinition verifies that editing an
// enabled execution replaces the live cron callback, not just the stored row.
func TestWorkerScheduledDispatchUsesUpdatedDefinition(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)
	httpServer := httptest.NewServer(srv.router)
	defer httpServer.Close()

	headers := make(http.Header)
	headers.Set("Authorization", "Bearer token")
	conn, _, err := websocket.Dial(ctx,
		"ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws",
		&websocket.DialOptions{HTTPHeader: headers, Subprotocols: []string{workerSubprotocol}},
	)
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
	readDispatch := func() workerprotocol.WorkerExecutionDispatch {
		t.Helper()
		for {
			_, payload, readErr := conn.Read(ctx)
			require.NoError(t, readErr)
			var envelope workerprotocol.WorkerEnvelope
			require.NoError(t, json.Unmarshal(payload, &envelope))
			if envelope.Type != "execution:dispatch" {
				continue
			}
			var dispatch workerprotocol.WorkerExecutionDispatch
			require.NoError(t, json.Unmarshal(envelope.Data, &dispatch))
			return dispatch
		}
	}

	send("worker:hello", workerprotocol.WorkerHello{
		WorkerID: "worker-1", BootID: "boot-update-schedule", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "build-host",
		Concurrency: 2, Capabilities: []string{"shell"},
	})
	_, payload, err := conn.Read(ctx)
	require.NoError(t, err)
	var welcome workerprotocol.WorkerEnvelope
	require.NoError(t, json.Unmarshal(payload, &welcome))
	require.Equal(t, "controller:welcome", welcome.Type)

	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Original backup","cron":"@every 1s","command":"echo original","enabled":true}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())
	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))

	first := readDispatch()
	require.Equal(t, definition.ID, first.TaskID)
	require.Equal(t, "Original backup", first.TaskName)
	require.Equal(t, "echo original", first.Script)

	update := workerExecutionDefinitionRequest(t, srv, http.MethodPut,
		"/api/workers/worker-1/executions/"+definition.ID,
		`{"name":"Updated backup","cron":"@every 1s","command":"echo updated","enabled":true}`)
	require.Equal(t, http.StatusOK, update.Code, update.Body.String())

	second := readDispatch()
	require.NotEqual(t, first.RunID, second.RunID)
	require.Equal(t, definition.ID, second.TaskID)
	require.Equal(t, "Updated backup", second.TaskName)
	require.Equal(t, "echo updated", second.Script)

	record, err := srv.workerDB.GetWorkerExecution(ctx, "worker-1", second.RunID)
	require.NoError(t, err)
	require.Equal(t, "Updated backup", record.TaskName)
	require.Equal(t, "dispatched", record.Status)
}


// TestWorkerScheduledOccurrenceFailsImmediatelyWhenWorkerIsOffline verifies
// scheduled work is recorded as failed rather than queued for a later reconnect.
func TestWorkerScheduledOccurrenceFailsImmediatelyWhenWorkerIsOffline(t *testing.T) {
	ctx := context.Background()
	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)

	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Offline backup","cron":"@every 1h","command":"echo backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())

	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))

	// The test Worker profile has no active session. Invoke the same dispatch
	// callback used by the cron scheduler to make this occurrence deterministic.
	srv.dispatchScheduledWorkerExecution(storage.WorkerExecutionDefinition{
		ID: definition.ID, WorkerID: definition.WorkerID, Name: definition.Name,
		Cron: definition.Cron, Command: definition.Command, Enabled: definition.Enabled,
	})

	runs, err := srv.workerDB.ListWorkerExecutions(ctx, definition.WorkerID, 10, 0)
	require.NoError(t, err)
	require.Len(t, runs, 1)
	require.Equal(t, "failed", runs[0].Status)
	require.Contains(t, runs[0].Error, "worker_unavailable")
}
