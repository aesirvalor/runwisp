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
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
	"github.com/stretchr/testify/require"
)

// TestWorkerManualDispatchEndToEnd covers the Controller API -> authenticated
// Worker session -> dispatch -> lifecycle/output acknowledgements -> persisted
// terminal run path. It deliberately uses the real WebSocket handler and
// SQLite repository rather than calling the session message handlers directly.
func TestWorkerManualDispatchEndToEnd(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	workerDB := newWorkerTestDB(t)
	token := "rwk_manual_dispatch_end_to_end"
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(
		ctx, "worker-e2e", "credential-e2e", "e2e-host",
		sha256.Sum256([]byte(token)), now,
	))

	srv, _, _, _ := setupServerWithOpts(t, func(opts *Options) {
		opts.WorkerDB = workerDB
	})
	httpServer := httptest.NewServer(srv.router)
	defer httpServer.Close()

	// Create a disabled definition: this test exercises an explicit manual
	// dispatch and must not depend on a cron firing.
	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-e2e/executions",
		`{"name":"E2E backup","cron":"0 2 * * *","command":"echo backup","enabled":false}`)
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
		WorkerID: "worker-e2e", BootID: "boot-e2e", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "e2e-host",
		Concurrency: 2, Capabilities: []string{"shell"},
	})
	welcome := readEnvelope()
	require.Equal(t, "controller:welcome", welcome.Type)

	// The run route must dispatch to this exact authenticated Worker session.
	runNow := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-e2e/executions/"+definition.ID+"/run", "")
	require.Equal(t, http.StatusAccepted, runNow.Code, runNow.Body.String())
	var dispatched struct {
		RunID    string `json:"runId"`
		WorkerID string `json:"workerId"`
		Status   string `json:"status"`
	}
	require.NoError(t, json.Unmarshal(runNow.Body.Bytes(), &dispatched))
	require.NotEmpty(t, dispatched.RunID)
	require.Equal(t, "worker-e2e", dispatched.WorkerID)
	require.Equal(t, "dispatched", dispatched.Status)

	dispatch := readEnvelope()
	require.Equal(t, "execution:dispatch", dispatch.Type)
	var command workerprotocol.WorkerExecutionDispatch
	require.NoError(t, json.Unmarshal(dispatch.Data, &command))
	require.Equal(t, dispatched.RunID, command.RunID)
	require.Equal(t, definition.ID, command.TaskID)
	require.Equal(t, "E2E backup", command.TaskName)
	require.Equal(t, "echo backup", command.Script)

	// Drive the Worker protocol through acceptance, start, output, heartbeat,
	// and completion, checking the Controller's durable state at the end.
	base := time.Now().UTC()
	send("execution:accepted", workerprotocol.WorkerExecutionAccepted{
		RunID: command.RunID, TaskID: definition.ID, AcceptedAtMs: base.UnixMilli(),
	})
	send("execution:started", workerprotocol.WorkerExecutionStarted{
		RunID: command.RunID, TaskID: definition.ID, StartedAtMs: base.Add(time.Second).UnixMilli(),
	})
	send("execution:output", workerprotocol.WorkerExecutionOutput{
		RunID: command.RunID, Sequence: 0, Stream: workerprotocol.StreamStdout, Data: "backup complete\n",
	})
	outputAck := readEnvelope()
	require.Equal(t, "execution:output:ack", outputAck.Type)
	var ack workerprotocol.WorkerExecutionOutputAck
	require.NoError(t, json.Unmarshal(outputAck.Data, &ack))
	require.Equal(t, command.RunID, ack.RunID)
	require.EqualValues(t, 0, ack.Sequence)

	heartbeatAt := base.Add(2 * time.Second)
	send("execution:heartbeat", workerprotocol.WorkerExecutionHeartbeat{
		RunID: command.RunID, SentAtMs: heartbeatAt.UnixMilli(),
	})
	send("execution:completed", workerprotocol.WorkerExecutionCompleted{
		RunID: command.RunID, TaskID: definition.ID,
		FinishedAtMs: base.Add(3 * time.Second).UnixMilli(),
		Status: workerprotocol.StatusSucceeded, LastOutputSequence: 0,
	})
	completionAck := readEnvelope()
	require.Equal(t, "execution:completed:ack", completionAck.Type)

	record, err := workerDB.GetWorkerExecution(ctx, "worker-e2e", command.RunID)
	require.NoError(t, err)
	require.Equal(t, "succeeded", record.Status)
	require.NotNil(t, record.AcceptedAt)
	require.NotNil(t, record.StartedAt)
	require.NotNil(t, record.LastHeartbeatAt)
	require.Equal(t, heartbeatAt.Truncate(time.Millisecond), *record.LastHeartbeatAt)
	require.NotNil(t, record.FinishedAt)
	require.EqualValues(t, 0, record.LastOutputSequence)

	chunks, err := workerDB.ListWorkerExecutionOutput(ctx, "worker-e2e", command.RunID, -1, 10)
	require.NoError(t, err)
	require.Equal(t, []storage.WorkerExecutionOutputChunk{{
		Sequence: 0, Stream: "stdout", Data: "backup complete\n",
	}}, chunks)

	detail := workerExecutionDefinitionRequest(t, srv, http.MethodGet,
		"/api/workers/worker-e2e/runs/"+command.RunID, "")
	require.Equal(t, http.StatusOK, detail.Code, detail.Body.String())
	var finalRun WorkerExecutionRunResponse
	require.NoError(t, json.Unmarshal(detail.Body.Bytes(), &finalRun))
	require.Equal(t, "succeeded", finalRun.Status)
	require.Equal(t, command.RunID, finalRun.RunID)
}


// TestControllerPersistsWorkerBusyRejection verifies that a Worker capacity
// refusal becomes a durable terminal run state in the Controller. The
// Controller must not queue or retry the rejected run.
func TestControllerPersistsWorkerBusyRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	workerDB := newWorkerTestDB(t)
	token := "rwk_worker_busy_rejection"
	require.NoError(t, workerDB.CreateWorker(
		ctx, "worker-busy", "credential-busy", "busy-host",
		sha256.Sum256([]byte(token)), time.Now().UTC(),
	))

	srv, _, _, _ := setupServerWithOpts(t, func(opts *Options) {
		opts.WorkerDB = workerDB
	})
	httpServer := httptest.NewServer(srv.router)
	defer httpServer.Close()

	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-busy/executions",
		`{"name":"Busy test","cron":"0 2 * * *","command":"echo busy","enabled":false}`)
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
		WorkerID: "worker-busy", BootID: "boot-busy", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "busy-host",
		Concurrency: 1, Capabilities: []string{"shell"},
	})
	require.Equal(t, "controller:welcome", readEnvelope().Type)

	runIDs := make([]string, 0, 2)
	for i := 0; i < 2; i++ {
		response := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
			"/api/workers/worker-busy/executions/"+definition.ID+"/run", "")
		require.Equal(t, http.StatusAccepted, response.Code, response.Body.String())
		var run struct {
			RunID  string `json:"runId"`
			Status string `json:"status"`
		}
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &run))
		require.NotEmpty(t, run.RunID)
		require.Equal(t, "dispatched", run.Status)
		runIDs = append(runIDs, run.RunID)

		dispatch := readEnvelope()
		require.Equal(t, "execution:dispatch", dispatch.Type)
		var command workerprotocol.WorkerExecutionDispatch
		require.NoError(t, json.Unmarshal(dispatch.Data, &command))
		require.Equal(t, run.RunID, command.RunID)
	}

	require.NotEqual(t, runIDs[0], runIDs[1])

	// The first dispatch remains outstanding. The Worker reports that the
	// second cannot be accepted because its configured capacity is full.
	send("execution:rejected", workerprotocol.WorkerExecutionRejected{
		RunID: runIDs[1], TaskID: definition.ID,
		Code: "worker_busy", Message: "worker execution capacity is full",
	})

	var rejected *storage.WorkerExecution
	require.Eventually(t, func() bool {
		record, getErr := workerDB.GetWorkerExecution(ctx, "worker-busy", runIDs[1])
		if getErr != nil || record.Status != "rejected" {
			return false
		}
		rejected = record
		return true
	}, time.Second, 10*time.Millisecond)

	require.Equal(t, "worker_busy", rejected.RejectionCode)
	require.Equal(t, "worker execution capacity is full", rejected.Error)
	require.NotNil(t, rejected.FinishedAt)

	first, err := workerDB.GetWorkerExecution(ctx, "worker-busy", runIDs[0])
	require.NoError(t, err)
	require.Equal(t, "dispatched", first.Status)
	require.Nil(t, first.FinishedAt)
}
