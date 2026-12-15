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

	executions, err := srv.workerDB.ListWorkerExecutions(context.Background(), "worker-1", 0, 10)
	require.NoError(t, err)
	require.Empty(t, executions, "offline Run Now must not create or queue a run")
}
