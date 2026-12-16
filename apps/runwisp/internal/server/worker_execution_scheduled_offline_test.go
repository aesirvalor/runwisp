// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package server

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"strings"
	"time"

	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
	"github.com/stretchr/testify/require"
)

// TestWorkerScheduledDispatchFailsWhenWorkerOffline verifies that a real
// scheduler firing creates one terminal failed run instead of queueing work
// for an unavailable Worker.
func TestWorkerScheduledDispatchFailsWhenWorkerOffline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)

	create := workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions",
		`{"name":"Offline backup","cron":"@every 1s","command":"echo should-not-run","enabled":true}`)
	require.Equal(t, http.StatusCreated, create.Code, create.Body.String())

	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(create.Body.Bytes(), &definition))

	// The test helper registers the Worker profile but does not connect a
	// session, so the scheduler must fail this occurrence immediately.
	var run storage.WorkerExecution
	require.Eventually(t, func() bool {
		runs, err := srv.workerDB.ListWorkerExecutions(ctx, "worker-1", 10, 0)
		if err != nil || len(runs) == 0 {
			return false
		}
		run = runs[0]
		return run.TaskID == definition.ID && run.Status == "failed"
	}, 3*time.Second, 20*time.Millisecond, "scheduled run should fail while its Worker is offline")

	require.Contains(t, run.Error, "worker_unavailable")
	require.NotNil(t, run.FinishedAt)
	require.Nil(t, run.AcceptedAt)
	require.Nil(t, run.StartedAt)

	// A later scheduler tick is a distinct scheduled occurrence, but neither
	// occurrence may remain queued or be revived while the Worker is offline.
	require.Eventually(t, func() bool {
		runs, err := srv.workerDB.ListWorkerExecutions(ctx, "worker-1", 10, 0)
		if err != nil || len(runs) < 2 {
			return false
		}
		for _, item := range runs {
			if item.TaskID != definition.ID || item.Status != "failed" || !containsWorkerUnavailable(item.Error) {
				return false
			}
		}
		return true
	}, 2500*time.Millisecond, 20*time.Millisecond, "each offline schedule occurrence should fail independently")
}

func containsWorkerUnavailable(message string) bool {
	return strings.Contains(message, "worker_unavailable")
}
