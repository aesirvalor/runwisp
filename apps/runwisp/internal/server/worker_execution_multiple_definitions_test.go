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
	"github.com/stretchr/testify/require"
)

// TestMultipleWorkerExecutionDefinitionsDispatchIndependently verifies that
// multiple enabled definitions assigned to one connected Worker each dispatch
// their own task identity and command through the shared scheduler.
func TestMultipleWorkerExecutionDefinitionsDispatchIndependently(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 7*time.Second)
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
	readEnvelope := func(readCtx context.Context) workerprotocol.WorkerEnvelope {
		t.Helper()
		_, payload, readErr := conn.Read(readCtx)
		require.NoError(t, readErr)
		var envelope workerprotocol.WorkerEnvelope
		require.NoError(t, json.Unmarshal(payload, &envelope))
		return envelope
	}

	send("worker:hello", workerprotocol.WorkerHello{
		WorkerID: "worker-1", BootID: "boot-multiple-definitions", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "build-host",
		Concurrency: 2, Capabilities: []string{"shell"},
	})
	require.Equal(t, "controller:welcome", readEnvelope(ctx).Type)

	createFirst := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Database backup","cron":"@every 1s","command":"echo database-backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, createFirst.Code, createFirst.Body.String())
	var first WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(createFirst.Body.Bytes(), &first))

	createSecond := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Files backup","cron":"@every 1s","command":"echo files-backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, createSecond.Code, createSecond.Body.String())
	var second WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(createSecond.Body.Bytes(), &second))
	require.NotEqual(t, first.ID, second.ID)

	// Read until each definition has produced at least one independent
	// scheduled dispatch. The scheduler may fire either definition first.
	received := make(map[string]workerprotocol.WorkerExecutionDispatch)
	readCtx, readCancel := context.WithTimeout(ctx, 4*time.Second)
	defer readCancel()
	for len(received) < 2 {
		envelope := readEnvelope(readCtx)
		if envelope.Type != "execution:dispatch" {
			continue
		}
		var dispatch workerprotocol.WorkerExecutionDispatch
		require.NoError(t, json.Unmarshal(envelope.Data, &dispatch))
		if dispatch.TaskID == first.ID || dispatch.TaskID == second.ID {
			if _, exists := received[dispatch.TaskID]; !exists {
				received[dispatch.TaskID] = dispatch
			}
		}
	}

	firstDispatch := received[first.ID]
	require.Equal(t, "Database backup", firstDispatch.TaskName)
	require.Equal(t, "echo database-backup", firstDispatch.Script)
	require.NotEmpty(t, firstDispatch.RunID)

	secondDispatch := received[second.ID]
	require.Equal(t, "Files backup", secondDispatch.TaskName)
	require.Equal(t, "echo files-backup", secondDispatch.Script)
	require.NotEmpty(t, secondDispatch.RunID)
	require.NotEqual(t, firstDispatch.RunID, secondDispatch.RunID)

	firstRecord, err := srv.workerDB.GetWorkerExecution(ctx, "worker-1", firstDispatch.RunID)
	require.NoError(t, err)
	require.Equal(t, first.ID, firstRecord.TaskID)
	require.Equal(t, "Database backup", firstRecord.TaskName)
	require.Equal(t, "dispatched", firstRecord.Status)

	secondRecord, err := srv.workerDB.GetWorkerExecution(ctx, "worker-1", secondDispatch.RunID)
	require.NoError(t, err)
	require.Equal(t, second.ID, secondRecord.TaskID)
	require.Equal(t, "Files backup", secondRecord.TaskName)
	require.Equal(t, "dispatched", secondRecord.Status)
}
