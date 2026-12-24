// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"testing"

	"github.com/coder/websocket"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

func TestConnectAuthenticatesAndCompletesWelcomeHandshake(t *testing.T) {
	helloCh := make(chan workerprotocol.WorkerHello, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Authorization"); got != "Bearer test-worker-token" {
			t.Errorf("Authorization header = %q, want bearer token", got)
		}
		if r.URL.RawQuery != "" {
			t.Errorf("WebSocket URL unexpectedly has query %q", r.URL.RawQuery)
		}

		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols:    []string{workerSubprotocol},
			CompressionMode: websocket.CompressionDisabled,
		})
		if err != nil {
			t.Errorf("accept WebSocket: %v", err)
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")

		messageType, payload, err := conn.Read(r.Context())
		if err != nil {
			t.Errorf("read worker hello: %v", err)
			return
		}
		if messageType != websocket.MessageText {
			t.Errorf("hello message type = %v, want text", messageType)
			return
		}
		var envelope workerprotocol.WorkerEnvelope
		if err := json.Unmarshal(payload, &envelope); err != nil {
			t.Errorf("decode hello envelope: %v", err)
			return
		}
		if envelope.Type != "worker:hello" {
			t.Errorf("hello type = %q, want worker:hello", envelope.Type)
			return
		}
		var hello workerprotocol.WorkerHello
		if err := json.Unmarshal(envelope.Data, &hello); err != nil {
			t.Errorf("decode hello data: %v", err)
			return
		}
		helloCh <- hello

		welcomeData, _ := json.Marshal(workerprotocol.ControllerWelcome{
			WorkerID:            "worker-123",
			SessionID:           "session-456",
			HeartbeatIntervalMs: 5000,
			HeartbeatTimeoutMs:  15000,
			MaxFrameBytes:       1048576,
			ServerTimeMs:        123456789,
		})
		response, _ := json.Marshal(workerprotocol.WorkerEnvelope{
			Type: "controller:welcome",
			Data: welcomeData,
		})
		if err := conn.Write(r.Context(), websocket.MessageText, response); err != nil {
			t.Errorf("write controller welcome: %v", err)
		}
	}))
	defer server.Close()

	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		ControllerURL: serverURL,
		WorkerID:      "worker-123",
		Credential:    "test-worker-token",
		Version:       "1.2.3",
		Concurrency:   4,
	}
	connection, err := connect(context.Background(), cfg, server.Client())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer connection.Close()

	if connection.Welcome.WorkerID != "worker-123" {
		t.Errorf("worker ID = %q, want worker-123", connection.Welcome.WorkerID)
	}
	if connection.Welcome.SessionID != "session-456" {
		t.Errorf("session ID = %q, want session-456", connection.Welcome.SessionID)
	}

	select {
	case hello := <-helloCh:
		if len(hello.BootID) != 32 {
			t.Errorf("boot ID length = %d, want 32 hex characters", len(hello.BootID))
		}
		if hello.WorkerID != "worker-123" {
			t.Errorf("worker ID = %q", hello.WorkerID)
		}
		if hello.Version != "1.2.3" || hello.Concurrency != 4 {
			t.Errorf("unexpected hello metadata: %+v", hello)
		}
		if hello.Os == "" || hello.Arch == "" {
			t.Errorf("hello is missing OS or architecture: %+v", hello)
		}
	default:
		t.Fatal("server did not receive worker hello")
	}
}

func TestBuildHelloPreservesProcessBootID(t *testing.T) {
	cfg := Config{WorkerID: "worker-123", BootID: "stable-process-boot-id", Version: "1.0.0"}
	first, err := buildHello(cfg)
	if err != nil {
		t.Fatal(err)
	}
	second, err := buildHello(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if first.BootID != cfg.BootID || second.BootID != cfg.BootID {
		t.Fatalf("hello boot IDs = %q and %q, want stable %q", first.BootID, second.BootID, cfg.BootID)
	}
}

func TestConnectRejectsServerWithoutWorkerSubprotocol(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{})
		if err != nil {
			t.Errorf("accept WebSocket: %v", err)
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
	}))
	defer server.Close()

	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	_, err = connect(context.Background(), Config{
		WorkerID:      "worker-123",
		ControllerURL: serverURL,
		Credential:    "test-worker-token",
		Version:       "1.0.0",
		Concurrency:   1,
	}, server.Client())
	if err == nil {
		t.Fatal("expected missing subprotocol to be rejected")
	}
}

func TestConnectTrustsDefaultControllerCA(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols: []string{workerSubprotocol},
		})
		if err != nil {
			t.Errorf("accept WebSocket: %v", err)
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		_, _, err = conn.Read(r.Context())
		if err != nil {
			return
		}
		welcomeData, _ := json.Marshal(workerprotocol.ControllerWelcome{
			WorkerID: "worker-123", SessionID: "session-456",
			HeartbeatIntervalMs: 5000, HeartbeatTimeoutMs: 15000, MaxFrameBytes: 1048576,
		})
		response, _ := json.Marshal(workerprotocol.WorkerEnvelope{Type: "controller:welcome", Data: welcomeData})
		_ = conn.Write(r.Context(), websocket.MessageText, response)
	}))
	defer server.Close()

	workDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(workDir, ".runwisp", "tls"), 0700); err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(workDir, ".runwisp", "tls", "cert.pem")
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(caPath, certPEM, 0600); err != nil {
		t.Fatal(err)
	}
	oldWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(workDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(oldWD) })
	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		ControllerURL: serverURL, WorkerID: "worker-123",
		Credential: "test-worker-token", Version: "1.0.0", Concurrency: 1,
	}
	connection, err := Connect(context.Background(), cfg)
	if err != nil {
		t.Fatalf("Connect with configured CA: %v", err)
	}
	defer connection.Close()
}

func TestControllerHTTPClientFallsBackWhenDefaultCAIsMissing(t *testing.T) {
	workDir := t.TempDir()
	oldWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(workDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(oldWD) })
	controllerURL, err := url.Parse("https://controller.example.com")
	if err != nil {
		t.Fatal(err)
	}
	client, err := controllerHTTPClient(Config{ControllerURL: controllerURL})
	if err != nil {
		t.Fatalf("missing optional CA should fall back to system roots: %v", err)
	}
	client.CloseIdleConnections()
}

func TestControllerHTTPClientRejectsInvalidDefaultCA(t *testing.T) {
	workDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(workDir, ".runwisp", "tls"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workDir, ".runwisp", "tls", "cert.pem"), []byte("not a certificate"), 0600); err != nil {
		t.Fatal(err)
	}
	oldWD, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(workDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(oldWD) })
	controllerURL, err := url.Parse("https://controller.example.com")
	if err != nil {
		t.Fatal(err)
	}
	_, err = controllerHTTPClient(Config{ControllerURL: controllerURL})
	if err == nil {
		t.Fatal("expected invalid default CA file to be rejected")
	}
}
