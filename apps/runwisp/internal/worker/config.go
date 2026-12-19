// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"go.yaml.in/yaml/v3"
)

const (
	defaultWorkerConcurrency = 1
	workerWebSocketPath      = "/api/v1/worker/ws"
	DefaultConfigPath        = "worker.yaml"
)

var ErrConfigCreated = errors.New("default worker configuration created")

type fileConfig struct {
	Worker struct {
		ID    string `yaml:"id"`
		Token string `yaml:"token"`
	} `yaml:"worker"`
	Controller struct {
		URL           string `yaml:"url"`
		CAFile        string `yaml:"ca_file"`
		AllowInsecure bool   `yaml:"allow_insecure"`
	} `yaml:"controller"`
	Execution struct {
		Concurrency int `yaml:"concurrency"`
	} `yaml:"execution"`
	Storage struct {
		StatePath string `yaml:"state_path"`
	} `yaml:"storage"`
	Logging struct {
		Directory string `yaml:"directory"`
		Level     string `yaml:"level"`
	} `yaml:"logging"`
}

// Config contains the settings needed by the standalone worker process.
type Config struct {
	WorkerID      string
	ControllerURL *url.URL
	CAFile        string
	Credential    string
	Version       string
	Concurrency   int
	StatePath     string
	LogDirectory  string
	LogLevel      string
	BootID        string
}

// LoadConfig loads YAML settings and applies RUNWISP_* environment overrides.
// If the file does not exist, a secure default file is created and
// ErrConfigCreated is returned so the caller can ask the operator to edit it.
func LoadConfig(version, configPath string) (Config, error) {
	if strings.TrimSpace(configPath) == "" {
		configPath = DefaultConfigPath
	}
	data, err := os.ReadFile(configPath)
	if errors.Is(err, os.ErrNotExist) {
		if err := createDefaultConfig(configPath); err != nil {
			return Config{}, err
		}
		return Config{}, fmt.Errorf("%w: %s; edit it and start the Worker again", ErrConfigCreated, configPath)
	}
	if err != nil {
		return Config{}, fmt.Errorf("read worker config %q: %w", configPath, err)
	}

	var raw fileConfig
	decoder := yaml.NewDecoder(strings.NewReader(string(data)))
	decoder.KnownFields(true)
	if err := decoder.Decode(&raw); err != nil {
		return Config{}, fmt.Errorf("parse worker config %q: %w", configPath, err)
	}

	workerID := envOr("RUNWISP_WORKER_ID", raw.Worker.ID)
	credential := envOr("RUNWISP_WORKER_TOKEN", raw.Worker.Token)
	controllerRaw := envOr("RUNWISP_CONTROLLER_URL", raw.Controller.URL)
	allowInsecure := raw.Controller.AllowInsecure
	if value, ok := os.LookupEnv("RUNWISP_WORKER_ALLOW_INSECURE"); ok && strings.TrimSpace(value) != "" {
		parsed, parseErr := strconv.ParseBool(strings.TrimSpace(value))
		if parseErr != nil {
			return Config{}, fmt.Errorf("RUNWISP_WORKER_ALLOW_INSECURE must be true or false")
		}
		allowInsecure = parsed
	}
	concurrency := raw.Execution.Concurrency
	if value, ok := os.LookupEnv("RUNWISP_WORKER_CONCURRENCY"); ok && strings.TrimSpace(value) != "" {
		concurrency, err = strconv.Atoi(strings.TrimSpace(value))
		if err != nil {
			return Config{}, fmt.Errorf("RUNWISP_WORKER_CONCURRENCY must be an integer between 1 and 1024")
		}
	}
	if concurrency == 0 {
		concurrency = defaultWorkerConcurrency
	}
	if concurrency < 1 || concurrency > 1024 {
		return Config{}, fmt.Errorf("execution.concurrency must be an integer between 1 and 1024")
	}

	statePath := envOr("RUNWISP_WORKER_STATE_PATH", raw.Storage.StatePath)
	if statePath == "" {
		statePath = "./data/worker.db"
	}
	logDirectory := envOr("RUNWISP_WORKER_LOG_DIRECTORY", raw.Logging.Directory)
	if logDirectory == "" {
		logDirectory = "./logs"
	}
	logLevel := envOr("RUNWISP_WORKER_LOG_LEVEL", raw.Logging.Level)
	if logLevel == "" {
		logLevel = "INFO"
	}
	if _, err := ParseLogLevel(logLevel); err != nil {
		return Config{}, err
	}
	if workerID == "" {
		return Config{}, fmt.Errorf("worker.id is required (or set RUNWISP_WORKER_ID)")
	}
	if !validWorkerID(workerID) {
		return Config{}, fmt.Errorf("worker.id must contain 1-128 letters, digits, dots, underscores, or hyphens and start with a letter or digit")
	}
	if credential == "" {
		return Config{}, fmt.Errorf("worker.token is required (or set RUNWISP_WORKER_TOKEN)")
	}
	controllerURL, err := url.Parse(strings.TrimSpace(controllerRaw))
	if err != nil {
		return Config{}, fmt.Errorf("invalid controller.url: %w", err)
	}
	if controllerURL.Host == "" {
		return Config{}, fmt.Errorf("controller.url is required and must include a host")
	}
	if controllerURL.User != nil {
		return Config{}, fmt.Errorf("invalid controller.url: credentials must not be embedded in the URL")
	}
	switch controllerURL.Scheme {
	case "https":
	case "http":
		if !allowInsecure {
			return Config{}, fmt.Errorf("insecure http:// controller URL rejected; set controller.allow_insecure: true only on a trusted network")
		}
	default:
		return Config{}, fmt.Errorf("invalid controller.url scheme %q (expected https or http)", controllerURL.Scheme)
	}
	if version == "" {
		version = "0.0.0"
	}

	return Config{
		WorkerID:      workerID,
		ControllerURL: controllerURL,
		CAFile:        strings.TrimSpace(raw.Controller.CAFile),
		Credential:    credential,
		Version:       version,
		Concurrency:   concurrency,
		StatePath:     statePath,
		LogDirectory:  logDirectory,
		LogLevel:      strings.ToUpper(strings.TrimSpace(logLevel)),
	}, nil
}

func createDefaultConfig(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return fmt.Errorf("create worker config directory: %w", err)
	}
	const contents = `# RunWisp Worker configuration.
# Keep this file private: it contains the Worker credential.

worker:
  id: ""
  token: ""

controller:
  url: "https://your-controller.example.com"
  # Optional PEM-encoded CA certificate used to verify a self-signed Controller.
  ca_file: ""
  allow_insecure: false

execution:
  concurrency: 1

storage:
  state_path: "./data/worker.db"

logging:
  directory: "./logs"
  level: "INFO"
`
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("worker config %q already exists; refusing to overwrite it", path)
		}
		return fmt.Errorf("create worker config %q: %w", path, err)
	}
	if _, err := file.WriteString(contents); err != nil {
		_ = file.Close()
		return fmt.Errorf("write worker config %q: %w", path, err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close worker config %q: %w", path, err)
	}
	return nil
}

func envOr(name, fallback string) string {
	if value, ok := os.LookupEnv(name); ok && strings.TrimSpace(value) != "" {
		return strings.TrimSpace(value)
	}
	return strings.TrimSpace(fallback)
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
