// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	defaultWorkerConcurrency = 1
	workerWebSocketPath      = "/api/v1/worker/ws"
)

// Config contains the settings needed by the standalone worker process.
// Credentials are read from the environment and are never included in URLs.
type Config struct {
	WorkerID      string
	ControllerURL *url.URL
	Credential    string
	Version       string
	Concurrency   int
	StatePath     string
	BootID        string
}

// LoadConfig reads worker settings from the environment. An empty credential
// means the worker is not configured; callers can use that to keep worker
// support opt-in on hosts that only run the controller.
func LoadConfig(version string) (Config, error) {
	credential := strings.TrimSpace(os.Getenv("RUNWISP_WORKER_TOKEN"))
	workerID := strings.TrimSpace(os.Getenv("RUNWISP_WORKER_ID"))
	if credential == "" && workerID == "" {
		return Config{}, nil
	}
	if workerID == "" {
		return Config{}, fmt.Errorf("RUNWISP_WORKER_ID is required when RUNWISP_WORKER_TOKEN is set")
	}
	if !validWorkerID(workerID) {
		return Config{}, fmt.Errorf("RUNWISP_WORKER_ID must contain 1-128 letters, digits, dots, underscores, or hyphens and start with a letter or digit")
	}
	if credential == "" {
		return Config{}, fmt.Errorf("RUNWISP_WORKER_TOKEN is required when RUNWISP_WORKER_ID is set")
	}

	rawURL := strings.TrimSpace(os.Getenv("RUNWISP_CONTROLLER_URL"))
	if rawURL == "" {
		return Config{}, fmt.Errorf("RUNWISP_CONTROLLER_URL is required when RUNWISP_WORKER_TOKEN is set")
	}
	controllerURL, err := url.Parse(rawURL)
	if err != nil {
		return Config{}, fmt.Errorf("invalid RUNWISP_CONTROLLER_URL: %w", err)
	}
	if controllerURL.Host == "" {
		return Config{}, fmt.Errorf("invalid RUNWISP_CONTROLLER_URL: host is required")
	}
	if controllerURL.User != nil {
		return Config{}, fmt.Errorf("invalid RUNWISP_CONTROLLER_URL: credentials must not be embedded in the URL")
	}
	allowInsecure := strings.EqualFold(strings.TrimSpace(os.Getenv("RUNWISP_WORKER_ALLOW_INSECURE")), "true")
	switch controllerURL.Scheme {
	case "https":
	case "http":
		if !allowInsecure {
			return Config{}, fmt.Errorf("insecure http:// controller URL rejected; set RUNWISP_WORKER_ALLOW_INSECURE=true only on a trusted network")
		}
	default:
		return Config{}, fmt.Errorf("invalid RUNWISP_CONTROLLER_URL scheme %q (expected https or http)", controllerURL.Scheme)
	}

	concurrency := defaultWorkerConcurrency
	if raw := strings.TrimSpace(os.Getenv("RUNWISP_WORKER_CONCURRENCY")); raw != "" {
		concurrency, err = strconv.Atoi(raw)
		if err != nil || concurrency < 1 || concurrency > 1024 {
			return Config{}, fmt.Errorf("RUNWISP_WORKER_CONCURRENCY must be an integer between 1 and 1024")
		}
	}
	if version == "" {
		version = "0.0.0"
	}

	statePath := strings.TrimSpace(os.Getenv("RUNWISP_WORKER_STATE_PATH"))
	if statePath == "" {
		configDir, err := os.UserConfigDir()
		if err != nil {
			return Config{}, fmt.Errorf("resolve worker state directory: %w", err)
		}
		statePath = filepath.Join(configDir, "runwisp", "workers", workerID, "worker.db")
	}

	return Config{
		WorkerID:      workerID,
		ControllerURL: controllerURL,
		Credential:    credential,
		Version:       version,
		Concurrency:   concurrency,
		StatePath:     statePath,
	}, nil
}

// WebSocketURL returns the worker endpoint, translating HTTPS to WSS and
// HTTP to WS. The credential is deliberately not part of the URL.
func (cfg Config) WebSocketURL() string {
	if cfg.ControllerURL == nil {
		return ""
	}
	u := *cfg.ControllerURL
	if u.Scheme == "https" {
		u.Scheme = "wss"
	} else if u.Scheme == "http" {
		u.Scheme = "ws"
	}
	u.Path = workerWebSocketPath
	u.RawPath = ""
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func validWorkerID(id string) bool {
	if len(id) == 0 || len(id) > 128 {
		return false
	}
	for i, r := range id {
		valid := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' ||
			r >= '0' && r <= '9' || (i > 0 && (r == '-' || r == '_' || r == '.'))
		if !valid {
			return false
		}
	}
	return true
}
