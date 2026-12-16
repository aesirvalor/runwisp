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
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
	"github.com/stretchr/testify/require"
)

// TestWorkerScheduledDispatchEndToEnd verifies that a real shared-scheduler
// firing creates a run and dispatches it to the assigned authenticated Worker
// session over the production WebSocket handler.
func TestWorkerScheduledDispatchEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	workerDB := newWorkerTestDB(t)
	token := "rwk_scheduled_dispatch_end_to_end"
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(
		ctx, "worker-scheduled", "credential-scheduled", "scheduled-host",
		sha256.Sum256([]byte(token)), now,
	))

	// Use the production shared cron scheduler. The short fixed interval makes
	// the scheduled callback deterministic without waiting for a wall-clock
	// cron boundary.
	scheduler := newWorkerExecutionDefinitionTestScheduler(t)
	srv, _, _, _ := setupServerWithOpts(t, func(opts *Options) {
		opts.WorkerDB = workerDB
		opts.Scheduler = scheduler
	})
	httpServer := httptest.NewServer(srv.router)
	defer httpServer.Close()

	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-scheduled/executions",
		`{"name":"Scheduled backup","cron":"@every 1s","command":"echo scheduled-backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())
	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))

	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+token)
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
		WorkerID: "worker-scheduled", BootID: "boot-scheduled", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "scheduled-host",
		Concurrency: 2, Capabilities: []string{"shell"},
	})
	welcome := readEnvelope()
	require.Equal(t, "controller:welcome", welcome.Type)

	// The next message must be produced by the cron callback, not by Run Now.
	dispatch := readEnvelope()
	require.Equal(t, "execution:dispatch", dispatch.Type)
	var command workerprotocol.WorkerExecutionDispatch
	require.NoError(t, json.Unmarshal(dispatch.Data, &command))
	require.NotEmpty(t, command.RunID)
	require.Equal(t, definition.ID, command.TaskID)
	require.Equal(t, "Scheduled backup", command.TaskName)
	require.Equal(t, "echo scheduled-backup", command.Script)

	record, err := workerDB.GetWorkerExecution(ctx, "worker-scheduled", command.RunID)
	require.NoError(t, err)
	require.Equal(t, definition.ID, record.ExecutionID)
	require.Equal(t, "dispatched", record.Status)
	require.Equal(t, "Scheduled backup", record.TaskName)
}
