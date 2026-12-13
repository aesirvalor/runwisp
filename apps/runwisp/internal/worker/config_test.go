// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLoadConfigDisabledWithoutCredential(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "")
	t.Setenv("RUNWISP_WORKER_ID", "")
	t.Setenv("RUNWISP_CONTROLLER_URL", "")
	t.Setenv("RUNWISP_WORKER_STATE_PATH", "")
	cfg, err := LoadConfig("1.2.3")
	require.NoError(t, err)
	assert.Empty(t, cfg.Credential)
	assert.Nil(t, cfg.ControllerURL)
	assert.Empty(t, cfg.StatePath)
}

func TestLoadConfigRequiresControllerURL(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-postgresbackup-cluster1")
	t.Setenv("RUNWISP_WORKER_ID", "worker-postgresbackup-cluster1")
	t.Setenv("RUNWISP_CONTROLLER_URL", "")
	_, err := LoadConfig("1.2.3")
	require.ErrorContains(t, err, "RUNWISP_CONTROLLER_URL is required")
}

func TestLoadConfigHTTPS(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-postgresbackup-cluster1")
	t.Setenv("RUNWISP_CONTROLLER_URL", "https://controller.example/base?discard=yes#fragment")
	t.Setenv("RUNWISP_WORKER_CONCURRENCY", "4")
	t.Setenv("RUNWISP_WORKER_STATE_PATH", "/var/lib/runwisp-worker/state.db")
	cfg, err := LoadConfig("1.2.3")
	require.NoError(t, err)
	assert.Equal(t, "worker-secret", cfg.Credential)
	assert.Equal(t, "worker-postgresbackup-cluster1", cfg.WorkerID)
	assert.Equal(t, 4, cfg.Concurrency)
	assert.Equal(t, "/var/lib/runwisp-worker/state.db", cfg.StatePath)
	assert.Equal(t, "wss://controller.example/api/v1/worker/ws", cfg.WebSocketURL())
}

func TestLoadConfigRejectsInsecureHTTPByDefault(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-postgresbackup-cluster1")
	t.Setenv("RUNWISP_CONTROLLER_URL", "http://localhost:9477")
	t.Setenv("RUNWISP_WORKER_ALLOW_INSECURE", "")
	_, err := LoadConfig("1.2.3")
	require.ErrorContains(t, err, "insecure")
}

func TestLoadConfigAllowsHTTPOnlyWhenExplicitlyEnabled(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-postgresbackup-cluster1")
	t.Setenv("RUNWISP_CONTROLLER_URL", "http://localhost:9477")
	t.Setenv("RUNWISP_WORKER_ALLOW_INSECURE", "true")
	cfg, err := LoadConfig("1.2.3")
	require.NoError(t, err)
	assert.Equal(t, "ws://localhost:9477/api/v1/worker/ws", cfg.WebSocketURL())
}

func TestLoadConfigRejectsURLCredentials(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-postgresbackup-cluster1")
	t.Setenv("RUNWISP_CONTROLLER_URL", "https://user:password@controller.example")
	_, err := LoadConfig("1.2.3")
	require.ErrorContains(t, err, "credentials must not be embedded")
}

func TestLoadConfigConcurrencyValidation(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-postgresbackup-cluster1")
	t.Setenv("RUNWISP_CONTROLLER_URL", "https://controller.example")
	t.Setenv("RUNWISP_WORKER_CONCURRENCY", "0")
	_, err := LoadConfig("1.2.3")
	require.ErrorContains(t, err, "between 1 and 1024")
}

func TestLoadConfigDefaults(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-postgresbackup-cluster1")
	t.Setenv("RUNWISP_CONTROLLER_URL", "https://controller.example")
	t.Setenv("RUNWISP_WORKER_CONCURRENCY", "")
	cfg, err := LoadConfig("")
	require.NoError(t, err)
	assert.Equal(t, defaultWorkerConcurrency, cfg.Concurrency)
	assert.Equal(t, "0.0.0", cfg.Version)
}

func TestLoadConfigDefaultsWorkerStatePath(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-default-state")
	t.Setenv("RUNWISP_CONTROLLER_URL", "https://controller.example")
	t.Setenv("RUNWISP_WORKER_STATE_PATH", "")
	cfg, err := LoadConfig("1.0.0")
	require.NoError(t, err)
	assert.True(t, strings.HasSuffix(cfg.StatePath, filepath.Join("runwisp", "workers", "worker-default-state", "worker.db")))
}

func TestLoadConfigRequiresWorkerID(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "")
	t.Setenv("RUNWISP_WORKER_ID", "")
	t.Setenv("RUNWISP_CONTROLLER_URL", "https://controller.example")
	_, err := LoadConfig("1.0.0")
	require.ErrorContains(t, err, "RUNWISP_WORKER_ID is required")
}

func TestLoadConfigRejectsInvalidWorkerID(t *testing.T) {
	t.Setenv("RUNWISP_WORKER_TOKEN", "worker-secret")
	t.Setenv("RUNWISP_WORKER_ID", "../other-worker")
	t.Setenv("RUNWISP_WORKER_ID", "../other-worker")
	t.Setenv("RUNWISP_CONTROLLER_URL", "https://controller.example")
	_, err := LoadConfig("1.0.0")
	require.ErrorContains(t, err, "RUNWISP_WORKER_ID must contain")
}
