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

// TestDisabledWorkerExecutionDefinitionNeverDispatches verifies that a
// disabled definition is excluded from the Controller's shared scheduler,
// even while its assigned Worker is connected and available.
func TestDisabledWorkerExecutionDefinitionNeverDispatches(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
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

	hello, err := json.Marshal(workerprotocol.WorkerHello{
		WorkerID: "worker-1", BootID: "boot-disabled", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "build-host",
		Concurrency: 2, Capabilities: []string{"shell"},
	})
	require.NoError(t, err)
	frame, err := json.Marshal(workerprotocol.WorkerEnvelope{
		Type: "worker:hello", Data: hello,
	})
	require.NoError(t, err)
	require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))

	_, welcomeFrame, err := conn.Read(ctx)
	require.NoError(t, err)
	var welcome workerprotocol.WorkerEnvelope
	require.NoError(t, json.Unmarshal(welcomeFrame, &welcome))
	require.Equal(t, "controller:welcome", welcome.Type)

	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Disabled backup","cron":"@every 1s","command":"echo must-not-run","enabled":false}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())

	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))
	require.False(t, definition.Enabled)

	// Wait longer than one scheduler interval. A disabled definition must
	// produce neither a dispatch frame nor a persisted execution record.
	readCtx, readCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer readCancel()
	_, _, readErr := conn.Read(readCtx)
	require.Error(t, readErr, "disabled definition must not send execution:dispatch")

	runs, err := srv.workerDB.ListWorkerExecutions(ctx, "worker-1", 10, 0)
	require.NoError(t, err)
	require.Empty(t, runs, "disabled definition must not create scheduled runs")
}
