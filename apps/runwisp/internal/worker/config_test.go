// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func clearWorkerEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		"RUNWISP_WORKER_TOKEN", "RUNWISP_WORKER_ID", "RUNWISP_CONTROLLER_URL",
		"RUNWISP_WORKER_STATE_PATH", "RUNWISP_WORKER_CONCURRENCY",
		"RUNWISP_WORKER_ALLOW_INSECURE", "RUNWISP_WORKER_LOG_DIRECTORY", "RUNWISP_WORKER_LOG_LEVEL",
	} {
		t.Setenv(key, "")
	}
}

func writeWorkerConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "worker.yaml")
	require.NoError(t, os.WriteFile(path, []byte(content), 0600))
	return path
}

const validWorkerYAML = `worker:
  id: "worker-postgresbackup-cluster1"
  token: "worker-secret"
controller:
  url: "https://controller.example/base?discard=yes#fragment"
  ca_file: "/etc/runwisp/controller-ca.crt"
  allow_insecure: false
execution:
  concurrency: 4
storage:
  state_path: "/var/lib/runwisp-worker/state.db"
logging:
  directory: "/var/log/runwisp-worker"
  level: "WARN"
`

func TestLoadConfigCreatesDefaultFileOnFirstRun(t *testing.T) {
	clearWorkerEnv(t)
	path := filepath.Join(t.TempDir(), "nested", "worker.yaml")
	_, err := LoadConfig("1.2.3", path)
	require.ErrorIs(t, err, ErrConfigCreated)
	info, statErr := os.Stat(path)
	require.NoError(t, statErr)
	assert.Equal(t, os.FileMode(0600), info.Mode().Perm())
	data, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	assert.Contains(t, string(data), "allow_insecure: false")
	assert.Contains(t, string(data), "state_path: \"./data/worker.db\"")
}

func TestLoadConfigDoesNotOverwriteExistingFile(t *testing.T) {
	clearWorkerEnv(t)
	path := writeWorkerConfig(t, "keep: this\n")
	_, err := LoadConfig("1.2.3", path)
	require.ErrorContains(t, err, "parse worker config")
	data, readErr := os.ReadFile(path)
	require.NoError(t, readErr)
	assert.Equal(t, "keep: this\n", string(data))
}

func TestLoadConfigYAML(t *testing.T) {
	clearWorkerEnv(t)
	path := writeWorkerConfig(t, validWorkerYAML)
	cfg, err := LoadConfig("1.2.3", path)
	require.NoError(t, err)
	assert.Equal(t, "worker-secret", cfg.Credential)
	assert.Equal(t, "worker-postgresbackup-cluster1", cfg.WorkerID)
	assert.Equal(t, 4, cfg.Concurrency)
	assert.Equal(t, "/var/lib/runwisp-worker/state.db", cfg.StatePath)
	assert.Equal(t, "/etc/runwisp/controller-ca.crt", cfg.CAFile)
	assert.Equal(t, "/var/log/runwisp-worker", cfg.LogDirectory)
	assert.Equal(t, "WARN", cfg.LogLevel)
	assert.Equal(t, "wss://controller.example/api/v1/worker/ws", cfg.WebSocketURL())
}

func TestLoadConfigEnvironmentOverridesYAML(t *testing.T) {
	clearWorkerEnv(t)
	path := writeWorkerConfig(t, validWorkerYAML)
	t.Setenv("RUNWISP_WORKER_TOKEN", "override-secret")
	t.Setenv("RUNWISP_WORKER_ID", "worker-override")
	t.Setenv("RUNWISP_CONTROLLER_URL", "https://override.example")
	t.Setenv("RUNWISP_WORKER_CONCURRENCY", "8")
	t.Setenv("RUNWISP_WORKER_STATE_PATH", "/tmp/override.db")
	t.Setenv("RUNWISP_WORKER_LOG_DIRECTORY", "/tmp/worker-logs")
	t.Setenv("RUNWISP_WORKER_LOG_LEVEL", "DBG")
	cfg, err := LoadConfig("1.2.3", path)
	require.NoError(t, err)
	assert.Equal(t, "override-secret", cfg.Credential)
	assert.Equal(t, "worker-override", cfg.WorkerID)
	assert.Equal(t, "wss://override.example/api/v1/worker/ws", cfg.WebSocketURL())
	assert.Equal(t, 8, cfg.Concurrency)
	assert.Equal(t, "/tmp/override.db", cfg.StatePath)
	assert.Equal(t, "/tmp/worker-logs", cfg.LogDirectory)
	assert.Equal(t, "DBG", cfg.LogLevel)
}

func TestLoadConfigRejectsInsecureHTTPByDefault(t *testing.T) {
	clearWorkerEnv(t)
	path := writeWorkerConfig(t, strings.Replace(validWorkerYAML, "https://controller.example/base?discard=yes#fragment", "http://localhost:9477", 1))
	_, err := LoadConfig("1.2.3", path)
	require.ErrorContains(t, err, "insecure")
}

func TestLoadConfigAllowsHTTPOnlyWhenExplicitlyEnabled(t *testing.T) {
	clearWorkerEnv(t)
	yaml := strings.Replace(validWorkerYAML, "https://controller.example/base?discard=yes#fragment", "http://localhost:9477", 1)
	yaml = strings.Replace(yaml, "allow_insecure: false", "allow_insecure: true", 1)
	cfg, err := LoadConfig("1.2.3", writeWorkerConfig(t, yaml))
	require.NoError(t, err)
	assert.Equal(t, "ws://localhost:9477/api/v1/worker/ws", cfg.WebSocketURL())
}

func TestLoadConfigRejectsURLCredentials(t *testing.T) {
	clearWorkerEnv(t)
	yaml := strings.Replace(validWorkerYAML, "https://controller.example/base?discard=yes#fragment", "https://user:password@controller.example", 1)
	_, err := LoadConfig("1.2.3", writeWorkerConfig(t, yaml))
	require.ErrorContains(t, err, "credentials must not be embedded")
}

func TestLoadConfigValidatesRequiredFieldsAndWorkerID(t *testing.T) {
	clearWorkerEnv(t)
	for _, tc := range []struct{ name, yaml, want string }{
		{"missing id", strings.Replace(validWorkerYAML, "worker-postgresbackup-cluster1", "", 1), "worker.id is required"},
		{"missing token", strings.Replace(validWorkerYAML, "worker-secret", "", 1), "worker.token is required"},
		{"invalid id", strings.Replace(validWorkerYAML, "worker-postgresbackup-cluster1", "../other-worker", 1), "worker.id must contain"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := LoadConfig("1.0.0", writeWorkerConfig(t, tc.yaml))
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestLoadConfigValidatesConcurrency(t *testing.T) {
	clearWorkerEnv(t)
	yaml := strings.Replace(validWorkerYAML, "concurrency: 4", "concurrency: -1", 1)
	_, err := LoadConfig("1.2.3", writeWorkerConfig(t, yaml))
	require.ErrorContains(t, err, "execution.concurrency")
}

func TestLoadConfigDefaults(t *testing.T) {
	clearWorkerEnv(t)
	yaml := strings.Replace(validWorkerYAML, "concurrency: 4", "concurrency: 0", 1)
	yaml = strings.Replace(yaml, "/var/lib/runwisp-worker/state.db", "", 1)
	yaml = strings.Replace(yaml, `directory: "/var/log/runwisp-worker"`, `directory: ""`, 1)
	yaml = strings.Replace(yaml, `level: "WARN"`, `level: ""`, 1)
	cfg, err := LoadConfig("", writeWorkerConfig(t, yaml))
	require.NoError(t, err)
	assert.Equal(t, defaultWorkerConcurrency, cfg.Concurrency)
	assert.Equal(t, "./data/worker.db", cfg.StatePath)
	assert.Equal(t, "./logs", cfg.LogDirectory)
	assert.Equal(t, "INFO", cfg.LogLevel)
	assert.Equal(t, "0.0.0", cfg.Version)
}

func TestLoadConfigRejectsUnknownYAMLFields(t *testing.T) {
	clearWorkerEnv(t)
	_, err := LoadConfig("1.0.0", writeWorkerConfig(t, validWorkerYAML+"unknown: true\n"))
	require.Error(t, err)
}

func TestLoadConfigAllowInsecureEnvironmentOverride(t *testing.T) {
	clearWorkerEnv(t)
	yaml := strings.Replace(validWorkerYAML, "https://controller.example/base?discard=yes#fragment", "http://localhost:9477", 1)
	path := writeWorkerConfig(t, yaml)
	t.Setenv("RUNWISP_WORKER_ALLOW_INSECURE", "true")
	cfg, err := LoadConfig("1.2.3", path)
	require.NoError(t, err)
	assert.Equal(t, "ws://localhost:9477/api/v1/worker/ws", cfg.WebSocketURL())
}

func TestLoadConfigReturnsConfigCreatedSentinel(t *testing.T) {
	clearWorkerEnv(t)
	_, err := LoadConfig("1.0.0", filepath.Join(t.TempDir(), "worker.yaml"))
	require.True(t, errors.Is(err, ErrConfigCreated))
}

func TestLoadConfigAllowsEmptyControllerCAFile(t *testing.T) {
	clearWorkerEnv(t)

	yaml := strings.Replace(
		validWorkerYAML,
		`ca_file: "/etc/runwisp/controller-ca.crt"`,
		`ca_file: ""`,
		1,
	)

	cfg, err := LoadConfig("1.2.3", writeWorkerConfig(t, yaml))
	require.NoError(t, err)
	assert.Empty(t, cfg.CAFile)
}

func TestLoadConfigRejectsUnknownControllerCAFileType(t *testing.T) {
	clearWorkerEnv(t)
	yaml := strings.Replace(validWorkerYAML, "allow_insecure: false", "ca_file: [not, a, string]\n  allow_insecure: false", 1)
	_, err := LoadConfig("1.2.3", writeWorkerConfig(t, yaml))
	require.Error(t, err)
}

func TestLoadConfigRejectsInvalidWorkerLogLevel(t *testing.T) {
	clearWorkerEnv(t)
	yaml := strings.Replace(validWorkerYAML, "level: \"WARN\"", "level: \"TRACE\"", 1)
	_, err := LoadConfig("1.2.3", writeWorkerConfig(t, yaml))
	require.ErrorContains(t, err, "invalid worker log level")
}
