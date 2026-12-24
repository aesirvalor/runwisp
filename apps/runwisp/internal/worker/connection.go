// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

const (
	defaultControllerCAPath = "./.runwisp/tls/cert.pem"
	workerSubprotocol       = "runwisp.worker.v1"
	handshakeTimeout        = 20 * time.Second
	maxHandshakeFrame       = 64 * 1024
)

// Connection is an authenticated Worker session after the Controller has
// accepted the worker:hello handshake.
type Connection struct {
	Conn        *websocket.Conn
	Welcome     workerprotocol.ControllerWelcome
	BootID      string
	Concurrency int
	RunStore    *RunStore
	Manager     *Manager
	writeMu     sync.Mutex
}

// Connect opens the authenticated WebSocket and completes the initial
// worker:hello/controller:welcome handshake.
func Connect(ctx context.Context, cfg Config) (*Connection, error) {
	return connect(ctx, cfg, nil)
}

// connect accepts an HTTP client so tests can trust an httptest TLS
// certificate. Production always uses the default certificate verification.
func connect(ctx context.Context, cfg Config, httpClient *http.Client) (*Connection, error) {
	if cfg.ControllerURL == nil || cfg.Credential == "" || !validWorkerID(cfg.WorkerID) {
		return nil, fmt.Errorf("worker connection requires a valid worker ID, controller URL, and credential")
	}

	if httpClient == nil {
		var err error
		httpClient, err = controllerHTTPClient(cfg)
		if err != nil {
			return nil, fmt.Errorf("configure controller TLS: %w", err)
		}
	}

	dialCtx, cancelDial := context.WithTimeout(ctx, handshakeTimeout)
	defer cancelDial()

	headers := make(http.Header)
	headers.Set("Authorization", "Bearer "+cfg.Credential)
	headers.Set("X-RunWisp-Worker-ID", cfg.WorkerID)
	conn, response, err := websocket.Dial(dialCtx, cfg.WebSocketURL(), &websocket.DialOptions{
		HTTPClient:      httpClient,
		HTTPHeader:      headers,
		Subprotocols:    []string{workerSubprotocol},
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		if response != nil && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
			return nil, &ControllerShutdownError{
				Code:    "worker_registration_rejected",
				Message: fmt.Sprintf("controller rejected worker registration (HTTP %d)", response.StatusCode),
				Retry:   false,
			}
		}
		return nil, fmt.Errorf("connect to controller: %w", err)
	}
	closeOnError := func(err error) (*Connection, error) {
		_ = conn.Close(websocket.StatusPolicyViolation, "worker handshake failed")
		return nil, err
	}

	if conn.Subprotocol() != workerSubprotocol {
		return closeOnError(fmt.Errorf("controller did not negotiate WebSocket subprotocol %q", workerSubprotocol))
	}
	conn.SetReadLimit(maxHandshakeFrame)

	hello, err := buildHello(cfg)
	if err != nil {
		return closeOnError(fmt.Errorf("build worker hello: %w", err))
	}
	data, err := json.Marshal(hello)
	if err != nil {
		return closeOnError(fmt.Errorf("encode worker hello: %w", err))
	}
	frame, err := json.Marshal(workerprotocol.WorkerEnvelope{
		Type: "worker:hello",
		Data: data,
	})
	if err != nil {
		return closeOnError(fmt.Errorf("encode worker envelope: %w", err))
	}

	handshakeCtx, cancelHandshake := context.WithTimeout(dialCtx, handshakeTimeout)
	defer cancelHandshake()
	if err := conn.Write(handshakeCtx, websocket.MessageText, frame); err != nil {
		return closeOnError(fmt.Errorf("send worker hello: %w", err))
	}

	messageType, payload, err := conn.Read(handshakeCtx)
	if err != nil {
		return closeOnError(fmt.Errorf("wait for controller welcome: %w", err))
	}
	if messageType != websocket.MessageText {
		return closeOnError(fmt.Errorf("expected a text controller welcome frame"))
	}

	var envelope workerprotocol.WorkerEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil {
		return closeOnError(fmt.Errorf("decode controller handshake frame: %w", err))
	}
	if envelope.Error != nil {
		return closeOnError(fmt.Errorf("controller rejected worker handshake (%s): %s", envelope.Error.Code, envelope.Error.Message))
	}
	switch envelope.Type {
	case "controller:welcome":
		var welcome workerprotocol.ControllerWelcome
		if len(envelope.Data) == 0 {
			return closeOnError(fmt.Errorf("controller welcome is missing data"))
		}
		if err := json.Unmarshal(envelope.Data, &welcome); err != nil {
			return closeOnError(fmt.Errorf("decode controller welcome: %w", err))
		}
		if welcome.WorkerID == "" || welcome.WorkerID != cfg.WorkerID || welcome.SessionID == "" {
			return closeOnError(fmt.Errorf("controller welcome has a missing or mismatched workerId, or missing sessionId"))
		}
		if welcome.HeartbeatIntervalMs <= 0 || welcome.HeartbeatTimeoutMs <= welcome.HeartbeatIntervalMs {
			return closeOnError(fmt.Errorf("controller welcome has invalid heartbeat interval/timeout"))
		}
		if welcome.MaxFrameBytes <= 0 {
			return closeOnError(fmt.Errorf("controller welcome has invalid maxFrameBytes"))
		}
		conn.SetReadLimit(int64(welcome.MaxFrameBytes))
		return &Connection{Conn: conn, Welcome: welcome, BootID: hello.BootID, Concurrency: cfg.Concurrency}, nil
	case "controller:goodbye":
		var goodbye workerprotocol.ControllerGoodbye
		if err := json.Unmarshal(envelope.Data, &goodbye); err != nil {
			return closeOnError(fmt.Errorf("decode controller goodbye: %w", err))
		}
		return closeOnError(&ControllerShutdownError{
			Code:         goodbye.Code,
			Message:      goodbye.Message,
			Retry:        goodbye.Retry,
			RetryAfterMs: goodbye.RetryAfterMs,
		})
	default:
		return closeOnError(fmt.Errorf("unexpected controller handshake message %q", envelope.Type))
	}
}

// writeEnvelope serializes all application writes on the WebSocket.
func (c *Connection) writeEnvelope(ctx context.Context, messageType string, payload any) error {
	data, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("encode %s payload: %w", messageType, err)
	}
	frame, err := json.Marshal(workerprotocol.WorkerEnvelope{Type: messageType, Data: data})
	if err != nil {
		return fmt.Errorf("encode %s envelope: %w", messageType, err)
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.Conn.Write(ctx, websocket.MessageText, frame)
}

// Close closes the WebSocket session.
func (c *Connection) Close() error {
	if c == nil || c.Conn == nil {
		return nil
	}
	return c.Conn.Close(websocket.StatusNormalClosure, "worker shutting down")
}

func buildHello(cfg Config) (workerprotocol.WorkerHello, error) {
	bootID := cfg.BootID
	if bootID == "" {
		var err error
		bootID, err = newBootID()
		if err != nil {
			return workerprotocol.WorkerHello{}, err
		}
	}
	host, _ := os.Hostname()
	return workerprotocol.WorkerHello{
		WorkerID:     cfg.WorkerID,
		BootID:       bootID,
		Version:      cfg.Version,
		Os:           runtime.GOOS,
		Arch:         runtime.GOARCH,
		Host:         host,
		Concurrency:  cfg.Concurrency,
		Capabilities: []string{},
	}, nil
}

func newBootID() (string, error) {
	bootIDBytes := make([]byte, 16)
	if _, err := rand.Read(bootIDBytes); err != nil {
		return "", err
	}
	return hex.EncodeToString(bootIDBytes), nil
}

// controllerHTTPClient builds an HTTP client that verifies the Controller
// certificate using system roots and, when present, the default RunWisp CA.
func controllerHTTPClient(cfg Config) (*http.Client, error) {
	transport, ok := http.DefaultTransport.(*http.Transport)
	if !ok {
		return nil, fmt.Errorf("default HTTP transport has unexpected type %T", http.DefaultTransport)
	}
	transport = transport.Clone()
	if cfg.ControllerURL == nil || cfg.ControllerURL.Scheme != "https" {
		return &http.Client{Transport: transport}, nil
	}

	pemData, err := os.ReadFile(filepath.Clean(defaultControllerCAPath))
	if errors.Is(err, os.ErrNotExist) {
		return &http.Client{Transport: transport}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read default controller CA file %q: %w", defaultControllerCAPath, err)
	}

	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	if !roots.AppendCertsFromPEM(pemData) {
		return nil, fmt.Errorf("default controller CA file %q contains no valid PEM certificates", defaultControllerCAPath)
	}
	transport.TLSClientConfig = &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    roots,
	}
	return &http.Client{Transport: transport}, nil
}
