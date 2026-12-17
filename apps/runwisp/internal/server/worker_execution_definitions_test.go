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

	"github.com/runwisp/runwisp/apps/runwisp/internal/model"
	"github.com/runwisp/runwisp/apps/runwisp/internal/runtime"
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
	"github.com/stretchr/testify/require"
)

func newWorkerExecutionDefinitionTestServer(t *testing.T, activeScheduler bool) (*Server, *runtime.Scheduler) {
	t.Helper()
	workerDB := newWorkerTestDB(t)
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(context.Background(), "worker-1", "credential-1", "build-host", sha256.Sum256([]byte("token")), now))

	var scheduler *runtime.Scheduler
	if activeScheduler {
		scheduler = runtime.NewScheduler(nil, map[string]*model.Task{}, time.UTC, nil)
		_, err := scheduler.Start()
		require.NoError(t, err)
		t.Cleanup(scheduler.Stop)
	}
	srv, _, _, _ := setupServerWithOpts(t, func(opts *Options) {
		opts.WorkerDB = workerDB
		opts.Scheduler = scheduler
	})
	return srv, scheduler
}

func workerExecutionDefinitionRequest(t *testing.T, srv *Server, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	w := httptest.NewRecorder()
	addAuth(req, srv)
	srv.router.ServeHTTP(w, req)
	return w
}

func TestWorkerExecutionDefinitionCRUDRegistersAndRemovesSchedule(t *testing.T) {
	srv, scheduler := newWorkerExecutionDefinitionTestServer(t, true)

	w := workerExecutionDefinitionRequest(t, srv, http.MethodPost, "/api/workers/worker-1/executions",
		`{"name":"Nightly backup","cron":"0 2 * * *","command":"#!/bin/bash\necho backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())

	var created WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &created))
	require.NotEmpty(t, created.ID)
	require.Equal(t, "worker-1", created.WorkerID)
	require.Equal(t, "Nightly backup", created.Name)
	require.Equal(t, "0 2 * * *", created.Cron)
	require.True(t, created.Enabled)

	// The route must register the definition on the shared scheduler.
	err := scheduler.AddExternalSchedule(created.ID, "@every 1s", func() {})
	require.Error(t, err, "definition schedule should already be registered")

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet, "/api/workers/worker-1/executions", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var listed struct {
		Items []WorkerExecutionDefinitionResponse `json:"items"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &listed))
	require.Len(t, listed.Items, 1)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet, "/api/workers/worker-1/executions/"+created.ID, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var fetched WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &fetched))
	require.Equal(t, created.ID, fetched.ID)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodPut, "/api/workers/worker-1/executions/"+created.ID,
		`{"name":"Nightly backup v2","cron":"30 2 * * *","command":"echo updated","enabled":false}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var updated WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &updated))
	require.Equal(t, "Nightly backup v2", updated.Name)
	require.Equal(t, "30 2 * * *", updated.Cron)
	require.False(t, updated.Enabled)

	// Disabling an execution removes its cron entry.
	require.NoError(t, scheduler.AddExternalSchedule(created.ID, "@every 1s", func() {}))
	scheduler.RemoveExternalSchedule(created.ID)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodPut, "/api/workers/worker-1/executions/"+created.ID,
		`{"name":"Nightly backup v2","cron":"30 2 * * *","command":"echo updated","enabled":true}`)
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.Error(t, scheduler.AddExternalSchedule(created.ID, "@every 1s", func() {}))

	w = workerExecutionDefinitionRequest(t, srv, http.MethodDelete, "/api/workers/worker-1/executions/"+created.ID, "")
	require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
	require.NoError(t, scheduler.AddExternalSchedule(created.ID, "@every 1s", func() {}))
	scheduler.RemoveExternalSchedule(created.ID)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet, "/api/workers/worker-1/executions/"+created.ID, "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
}

func TestWorkerExecutionDefinitionRejectsInvalidCronAndWrongWorker(t *testing.T) {
	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)

	w := workerExecutionDefinitionRequest(t, srv, http.MethodPost, "/api/workers/worker-1/executions",
		`{"name":"Bad schedule","cron":"not a cron","command":"echo no","enabled":true}`)
	require.Equal(t, http.StatusBadRequest, w.Code, w.Body.String())

	w = workerExecutionDefinitionRequest(t, srv, http.MethodPost, "/api/workers/missing-worker/executions",
		`{"name":"Backup","cron":"0 2 * * *","command":"echo backup","enabled":true}`)
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())

	w = workerExecutionDefinitionRequest(t, srv, http.MethodPost, "/api/workers/worker-1/executions",
		`{"name":"Backup","cron":"0 2 * * *","command":"echo backup","enabled":true}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var created WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &created))

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet, "/api/workers/missing-worker/executions/"+created.ID, "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
	w = workerExecutionDefinitionRequest(t, srv, http.MethodDelete, "/api/workers/missing-worker/executions/"+created.ID, "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
}

func TestWorkerExecutionDefinitionCannotEnableWithoutScheduler(t *testing.T) {
	srv, _ := newWorkerExecutionDefinitionTestServer(t, false)

	w := workerExecutionDefinitionRequest(t, srv, http.MethodPost, "/api/workers/worker-1/executions",
		`{"name":"Backup","cron":"0 2 * * *","command":"echo backup","enabled":true}`)
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())

	// Disabled definitions can be prepared in a mode where scheduling is inactive.
	w = workerExecutionDefinitionRequest(t, srv, http.MethodPost, "/api/workers/worker-1/executions",
		`{"name":"Backup","cron":"0 2 * * *","command":"echo backup","enabled":false}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
}

func TestWorkerExecutionRunNowRejectsOfflineWorker(t *testing.T) {
	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)

	w := workerExecutionDefinitionRequest(t, srv, http.MethodPost, "/api/workers/worker-1/executions",
		`{"name":"Manual backup","cron":"0 2 * * *","command":"echo backup","enabled":false}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var created WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &created))

	w = workerExecutionDefinitionRequest(t, srv, http.MethodPost,
		"/api/workers/worker-1/executions/"+created.ID+"/run", "")
	require.Equal(t, http.StatusConflict, w.Code, w.Body.String())
	require.Contains(t, w.Body.String(), "assigned worker is offline")
}

func TestWorkerExecutionRunHistoryAndOutputAPI(t *testing.T) {
	srv, _ := newWorkerExecutionDefinitionTestServer(t, true)
	ctx := context.Background()

	w := workerExecutionDefinitionRequest(t, srv, http.MethodPost, "/api/workers/worker-1/executions",
		`{"name":"History backup","cron":"0 2 * * *","command":"echo backup","enabled":false}`)
	require.Equal(t, http.StatusCreated, w.Code, w.Body.String())
	var definition WorkerExecutionDefinitionResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &definition))

	now := time.Now().UTC()
	run, created, err := srv.workerDB.CreateDispatchedWorkerExecution(
		ctx, "worker-1", "01ARZ3NDEKTSV4RRFFQ69G5FAV", definition.ID, definition.Name, now,
	)
	require.NoError(t, err)
	require.True(t, created)
	_, olderCreated, err := srv.workerDB.CreateDispatchedWorkerExecution(
		ctx, "worker-1", "01ARZ3NDEKTSV4RRFFQ69G5FAW", definition.ID, definition.Name, now.Add(-time.Minute),
	)
	require.NoError(t, err)
	require.True(t, olderCreated)
	require.NoError(t, srv.workerDB.AcceptWorkerExecution(ctx, "worker-1", run.RunID, definition.ID, now.Add(time.Second)))
	require.NoError(t, srv.workerDB.StartWorkerExecution(ctx, "worker-1", run.RunID, definition.ID, now.Add(2*time.Second)))
	_, err = srv.workerDB.AppendWorkerExecutionOutput(ctx, "worker-1", run.RunID, definition.ID,
		storage.WorkerExecutionOutputChunk{Sequence: 0, Stream: "stdout", Data: "hello\n"}, now.Add(3*time.Second))
	require.NoError(t, err)
	_, err = srv.workerDB.AppendWorkerExecutionOutput(ctx, "worker-1", run.RunID, definition.ID,
		storage.WorkerExecutionOutputChunk{Sequence: 1, Stream: "stderr", Data: "warning\n"}, now.Add(4*time.Second))
	require.NoError(t, err)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet, "/api/workers/worker-1/runs?limit=1", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var listed struct {
		Items      []WorkerExecutionRunResponse `json:"items"`
		NextOffset *int                         `json:"nextOffset"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &listed))
	require.Len(t, listed.Items, 1)
	require.Equal(t, run.RunID, listed.Items[0].RunID)
	require.NotNil(t, listed.NextOffset)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet,
		"/api/workers/worker-1/runs/"+run.RunID, "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var detail WorkerExecutionRunResponse
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &detail))
	require.Equal(t, run.RunID, detail.RunID)
	require.Equal(t, definition.ID, detail.ExecutionID)
	require.Equal(t, "running", detail.Status)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet,
		"/api/workers/worker-1/runs/"+run.RunID+"/output", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	var output struct {
		Items []WorkerExecutionOutputChunkResponse `json:"items"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &output))
	require.Len(t, output.Items, 2)
	require.Equal(t, int64(0), output.Items[0].Sequence)
	require.Equal(t, "stdout", output.Items[0].Stream)
	require.Equal(t, "hello\n", output.Items[0].Data)
	require.Equal(t, int64(1), output.Items[1].Sequence)
	require.Equal(t, "stderr", output.Items[1].Stream)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet,
		"/api/workers/worker-1/runs/"+run.RunID+"/output?afterSequence=0", "")
	require.Equal(t, http.StatusOK, w.Code, w.Body.String())
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &output))
	require.Len(t, output.Items, 1)
	require.Equal(t, int64(1), output.Items[0].Sequence)

	w = workerExecutionDefinitionRequest(t, srv, http.MethodGet,
		"/api/workers/missing-worker/runs/"+run.RunID, "")
	require.Equal(t, http.StatusNotFound, w.Code, w.Body.String())
}


func TestWorkerExecutionSchedulesRestoreFromPersistentDefinitions(t *testing.T) {
	workerDB := newWorkerTestDB(t)
	ctx := context.Background()
	now := time.Now().UTC()
	require.NoError(t, workerDB.CreateWorker(ctx, "worker-1", "credential-1", "build-host", sha256.Sum256([]byte("token")), now))

	enabled := storage.WorkerExecutionDefinition{
		ID: "01ARZ3NDEKTSV4RRFFQ69G5FAV", WorkerID: "worker-1",
		Name: "Restored backup", Cron: "@every 1h", Command: "echo restored", Enabled: true,
	}
	disabled := storage.WorkerExecutionDefinition{
		ID: "01ARZ3NDEKTSV4RRFFQ69G5FAW", WorkerID: "worker-1",
		Name: "Disabled backup", Cron: "@every 1h", Command: "echo disabled", Enabled: false,
	}
	require.NoError(t, workerDB.CreateWorkerExecutionDefinition(ctx, enabled, now))
	require.NoError(t, workerDB.CreateWorkerExecutionDefinition(ctx, disabled, now))

	scheduler := runtime.NewScheduler(nil, map[string]*model.Task{}, time.UTC, nil)
	_, err := scheduler.Start()
	require.NoError(t, err)
	t.Cleanup(scheduler.Stop)

	// Constructing the Controller restores enabled definitions from SQLite.
	_, _, _, _ = setupServerWithOpts(t, func(opts *Options) {
		opts.WorkerDB = workerDB
		opts.Scheduler = scheduler
	})

	// Existing registration means restoration added the enabled schedule.
	require.Error(t, scheduler.AddExternalSchedule(enabled.ID, "@every 2h", func() {}))
	// Disabled definitions are deliberately absent and can be registered.
	require.NoError(t, scheduler.AddExternalSchedule(disabled.ID, "@every 2h", func() {}))
	scheduler.RemoveExternalSchedule(disabled.ID)
}
