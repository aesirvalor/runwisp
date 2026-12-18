package worker

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWorkerLoggerWritesExpectedFormat(t *testing.T) {
	dir := t.TempDir()

	logger, err := NewWorkerLogger(dir, "INFO")
	require.NoError(t, err)
	defer logger.Close()

	logger.Info("controller connected")

	data, err := os.ReadFile(filepath.Join(dir, "worker.log"))
	require.NoError(t, err)

	line := strings.TrimSpace(string(data))

	pattern := regexp.MustCompile(
		`^\d{8} \d{2}:\d{2}:\d{2}\|INFO\|.*diagnostic_log_test\.go:\d+ \|=> controller connected$`,
	)
	require.Regexp(t, pattern, line)
}

func TestWorkerLoggerFiltersDebugByDefault(t *testing.T) {
	dir := t.TempDir()

	logger, err := NewWorkerLogger(dir, "")
	require.NoError(t, err)
	defer logger.Close()

	logger.Debug("debug message")
	logger.Info("info message")

	data, err := os.ReadFile(filepath.Join(dir, "worker.log"))
	require.NoError(t, err)

	content := string(data)
	require.NotContains(t, content, "debug message")
	require.Contains(t, content, "|INFO|")
	require.Contains(t, content, "info message")
}

func TestWorkerLoggerIncludesDebugWhenEnabled(t *testing.T) {
	dir := t.TempDir()

	logger, err := NewWorkerLogger(dir, "DBG")
	require.NoError(t, err)
	defer logger.Close()

	logger.Debug("debug message")

	data, err := os.ReadFile(filepath.Join(dir, "worker.log"))
	require.NoError(t, err)

	require.Contains(t, string(data), "|DBG|")
	require.Contains(t, string(data), "debug message")
}

func TestWorkerLoggerErrorIncludesStackTrace(t *testing.T) {
	dir := t.TempDir()

	logger, err := NewWorkerLogger(dir, "INFO")
	require.NoError(t, err)
	defer logger.Close()

	logger.Errorf("execution failed: %s", "test error")

	data, err := os.ReadFile(filepath.Join(dir, "worker.log"))
	require.NoError(t, err)

	content := string(data)
	require.Contains(t, content, "|ERR|")
	require.Contains(t, content, "execution failed: test error")
	require.Contains(t, content, "TestWorkerLoggerErrorIncludesStackTrace")
	require.Contains(t, content, "diagnostic_log_test.go")
}

func TestWorkerLoggerFallsBackWhenLogDirectoryUnavailable(t *testing.T) {
	dir := t.TempDir()

	// A regular file cannot be used as a directory.
	blockingPath := filepath.Join(dir, "not-a-directory")
	require.NoError(t, os.WriteFile(blockingPath, []byte("block"), 0600))

	logger, err := NewWorkerLogger(blockingPath, "INFO")
	require.Error(t, err)
	require.NotNil(t, logger)

	// Logging must remain safe even when the diagnostic file cannot be opened.
	require.NotPanics(t, func() {
		logger.Info("fallback logging works")
		logger.Errorf("fallback error logging works")
	})

	require.NoError(t, logger.Close())
}
