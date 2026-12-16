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

func TestMultipleWorkersReceiveOnlyAssignedExecutions(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()

	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)

	now := time.Now().UTC()
	require.NoError(t, srv.workerDB.CreateWorker(
		ctx, "worker-2", "credential-2", "worker-two-host",
		sha256.Sum256([]byte("token-2")), now,
	))

	httpServer := httptest.NewServer(srv.router)
	defer httpServer.Close()

	connect := func(workerID, token, bootID string) *websocket.Conn {
		t.Helper()
		headers := make(http.Header)
		headers.Set("Authorization", "Bearer "+token)

		conn, _, err := websocket.Dial(ctx,
			"ws"+strings.TrimPrefix(httpServer.URL, "http")+"/api/v1/worker/ws",
			&websocket.DialOptions{
				HTTPHeader:   headers,
				Subprotocols: []string{workerSubprotocol},
			},
		)
		require.NoError(t, err)

		data, err := json.Marshal(workerprotocol.WorkerHello{
			WorkerID: workerID, BootID: bootID, Version: "1.0.0",
			Os: "linux", Arch: "amd64", Host: workerID + "-host",
			Concurrency: 2, Capabilities: []string{"shell"},
		})
		require.NoError(t, err)

		frame, err := json.Marshal(workerprotocol.WorkerEnvelope{
			Type: "worker:hello", Data: data,
		})
		require.NoError(t, err)
		require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))

		_, payload, err := conn.Read(ctx)
		require.NoError(t, err)
		var welcome workerprotocol.WorkerEnvelope
		require.NoError(t, json.Unmarshal(payload, &welcome))
		require.Equal(t, "controller:welcome", welcome.Type)

		return conn
	}

	worker1 := connect("worker-1", "token", "boot-worker-1")
	defer worker1.CloseNow()

	worker2 := connect("worker-2", "token-2", "boot-worker-2")
	defer worker2.CloseNow()

	create := func(workerID, body string) WorkerExecutionDefinitionResponse {
		t.Helper()
		response := workerExecutionDefinitionRequest(
			t, srv, http.MethodPost,
			"/api/workers/"+workerID+"/executions", body,
		)
		require.Equal(t, http.StatusCreated, response.Code, response.Body.String())

		var definition WorkerExecutionDefinitionResponse
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &definition))
		return definition
	}

	definition1 := create("worker-1",
		`{"name":"Worker one backup","cron":"@every 1s","command":"echo worker-one","enabled":true}`)
	definition2 := create("worker-2",
		`{"name":"Worker two backup","cron":"@every 1s","command":"echo worker-two","enabled":true}`)

	require.NotEqual(t, definition1.ID, definition2.ID)

	readDispatch := func(conn *websocket.Conn) workerprotocol.WorkerExecutionDispatch {
		t.Helper()
		readCtx, readCancel := context.WithTimeout(ctx, 4*time.Second)
		defer readCancel()

		for {
			_, payload, err := conn.Read(readCtx)
			require.NoError(t, err)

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

	dispatch1 := readDispatch(worker1)
	dispatch2 := readDispatch(worker2)

	require.Equal(t, definition1.ID, dispatch1.TaskID)
	require.Equal(t, "Worker one backup", dispatch1.TaskName)
	require.Equal(t, "echo worker-one", dispatch1.Script)
	require.NotEmpty(t, dispatch1.RunID)

	require.Equal(t, definition2.ID, dispatch2.TaskID)
	require.Equal(t, "Worker two backup", dispatch2.TaskName)
	require.Equal(t, "echo worker-two", dispatch2.Script)
	require.NotEmpty(t, dispatch2.RunID)

	require.NotEqual(t, dispatch1.RunID, dispatch2.RunID)

	record1, err := srv.workerDB.GetWorkerExecution(ctx, "worker-1", dispatch1.RunID)
	require.NoError(t, err)
	require.Equal(t, definition1.ID, record1.TaskID)
	require.Equal(t, "dispatched", record1.Status)

	record2, err := srv.workerDB.GetWorkerExecution(ctx, "worker-2", dispatch2.RunID)
	require.NoError(t, err)
	require.Equal(t, definition2.ID, record2.TaskID)
	require.Equal(t, "dispatched", record2.Status)
}
