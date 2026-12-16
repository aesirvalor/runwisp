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

// TestWorkerMissedScheduledRunIsNotReplayedAfterReconnect verifies that a
// schedule occurrence missed while its Worker is offline remains failed after
// reconnect, while a subsequent occurrence can dispatch normally.
func TestWorkerMissedScheduledRunIsNotReplayedAfterReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()

	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)
	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Missed backup","cron":"@every 1s","command":"echo scheduled-backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())

	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))

	// No session is connected yet. Capture the first occurrence, which must
	// become terminally failed rather than waiting in a dispatch queue.
	var missed storage.WorkerExecution
	require.Eventually(t, func() bool {
		runs, err := srv.workerDB.ListWorkerExecutions(ctx, "worker-1", 10, 0)
		if err != nil || len(runs) == 0 {
			return false
		}
		for _, run := range runs {
			if run.TaskID == definition.ID && run.Status == "failed" {
				missed = run
				return true
			}
		}
		return false
	}, 2500*time.Millisecond, 20*time.Millisecond, "offline occurrence should be marked failed")
	require.Contains(t, missed.Error, "worker_unavailable")
	require.NotNil(t, missed.FinishedAt)

	// Connect the Worker after the missed occurrence has already failed.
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
		WorkerID: "worker-1", BootID: "boot-missed-replay", Version: "1.0.0",
		Os: "linux", Arch: "amd64", Host: "build-host",
		Concurrency: 2, Capabilities: []string{"shell"},
	})
	require.NoError(t, err)
	frame, err := json.Marshal(workerprotocol.WorkerEnvelope{Type: "worker:hello", Data: hello})
	require.NoError(t, err)
	require.NoError(t, conn.Write(ctx, websocket.MessageText, frame))

	_, welcomeFrame, err := conn.Read(ctx)
	require.NoError(t, err)
	var welcome workerprotocol.WorkerEnvelope
	require.NoError(t, json.Unmarshal(welcomeFrame, &welcome))
	require.Equal(t, "controller:welcome", welcome.Type)

	// The next future cron tick should dispatch a new run. It must not replay
	// the earlier failed RunID.
	readCtx, readCancel := context.WithTimeout(ctx, 3*time.Second)
	defer readCancel()
	_, dispatchFrame, err := conn.Read(readCtx)
	require.NoError(t, err, "the next future scheduled occurrence should dispatch")
	var envelope workerprotocol.WorkerEnvelope
	require.NoError(t, json.Unmarshal(dispatchFrame, &envelope))
	require.Equal(t, "execution:dispatch", envelope.Type)

	var dispatch workerprotocol.WorkerExecutionDispatch
	require.NoError(t, json.Unmarshal(envelope.Data, &dispatch))
	require.Equal(t, definition.ID, dispatch.TaskID)
	require.NotEqual(t, missed.RunID, dispatch.RunID, "a missed run must never be replayed")

	runs, err := srv.workerDB.ListWorkerExecutions(ctx, "worker-1", 10, 0)
	require.NoError(t, err)
	var foundMissed, foundNew bool
	for _, run := range runs {
		switch run.RunID {
		case missed.RunID:
			foundMissed = true
			require.Equal(t, "failed", run.Status)
			require.Contains(t, run.Error, "worker_unavailable")
		case dispatch.RunID:
			foundNew = true
			require.Equal(t, "dispatched", run.Status)
		}
	}
	require.True(t, foundMissed, "the missed occurrence must remain in history")
	require.True(t, foundNew, "the later occurrence must be persisted as a new run")
}
