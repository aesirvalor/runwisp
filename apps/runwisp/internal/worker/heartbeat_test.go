// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

func TestRunSendsSessionReadyUsesTransportPingAndGoodbye(t *testing.T) {
	serverDone := make(chan error, 1)
	pongDone := make(chan struct{})
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols: []string{workerSubprotocol},
		})
		if err != nil {
			serverDone <- err
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")

		_, _, err = conn.Read(r.Context()) // worker:hello
		if err != nil {
			serverDone <- err
			return
		}
		welcomeData, _ := json.Marshal(workerprotocol.ControllerWelcome{
			WorkerID: "worker-heartbeat-test", SessionID: "session-1",
			HeartbeatIntervalMs: 1000, HeartbeatTimeoutMs: 5000,
			MaxFrameBytes: 64 * 1024, ServerTimeMs: time.Now().UnixMilli(),
		})
		welcome, _ := json.Marshal(workerprotocol.WorkerEnvelope{Type: "controller:welcome", Data: welcomeData})
		if err := conn.Write(r.Context(), websocket.MessageText, welcome); err != nil {
			serverDone <- err
			return
		}

		_, readyFrame, err := conn.Read(r.Context())
		if err != nil {
			serverDone <- err
			return
		}
		var readyEnvelope workerprotocol.WorkerEnvelope
		if err := json.Unmarshal(readyFrame, &readyEnvelope); err != nil || readyEnvelope.Type != "worker:session:ready" {
			serverDone <- errors.New("expected worker:session:ready reconciliation barrier")
			return
		}
		var ready workerprotocol.WorkerSessionReady
		if err := json.Unmarshal(readyEnvelope.Data, &ready); err != nil {
			serverDone <- err
			return
		}
		if ready.BootID == "" || ready.Capacity != 3 || ready.ActiveCount != 1 || len(ready.ActiveExecutions) != 1 {
			serverDone <- errors.New("session-ready inventory/capacity did not match")
			return
		}

		// Keep a reader active while Ping waits: coder/websocket processes
		// control-frame Pong responses from its read loop.
		readDone := make(chan error, 1)
		go func() {
			_, frame, readErr := conn.Read(r.Context())
			if readErr != nil {
				readDone <- readErr
				return
			}
			var envelope workerprotocol.WorkerEnvelope
			if err := json.Unmarshal(frame, &envelope); err != nil {
				readDone <- err
				return
			}
			if envelope.Type != "worker:goodbye" {
				readDone <- errors.New("shutdown did not send worker:goodbye")
				return
			}
			readDone <- nil
		}()

		pingCtx, cancelPing := context.WithTimeout(r.Context(), 2*time.Second)
		err = conn.Ping(pingCtx)
		cancelPing()
		if err != nil {
			serverDone <- err
			return
		}
		close(pongDone)

		if err := <-readDone; err != nil {
			serverDone <- err
			return
		}
		serverDone <- nil
	}))
	defer server.Close()

	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := connect(context.Background(), Config{
		WorkerID: "worker-heartbeat-test", ControllerURL: serverURL, Credential: "test-token", Version: "test", Concurrency: 3,
	}, server.Client())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	runDone := make(chan error, 1)
	go func() {
		runDone <- connection.Run(ctx, func() []workerprotocol.WorkerExecutionRef {
			return []workerprotocol.WorkerExecutionRef{{ExecutionID: "exec-1", Status: "running"}}
		})
	}()

	// The server's control-frame Ping must receive an automatic WebSocket Pong.
	select {
	case <-time.After(50 * time.Millisecond):
	}
	cancel()
	if err := <-runDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if err := <-serverDone; err != nil {
		t.Fatalf("server session: %v", err)
	}
}


func TestRunDetectsUnresponsiveControllerTransport(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols: []string{workerSubprotocol},
		})
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")

		_, _, err = conn.Read(r.Context()) // worker:hello
		if err != nil {
			return
		}
		welcomeData, _ := json.Marshal(workerprotocol.ControllerWelcome{
			WorkerID: "worker-heartbeat-test", SessionID: "session-1",
			HeartbeatIntervalMs: 50, HeartbeatTimeoutMs: 180,
			MaxFrameBytes: 64 * 1024, ServerTimeMs: time.Now().UnixMilli(),
		})
		welcome, _ := json.Marshal(workerprotocol.WorkerEnvelope{Type: "controller:welcome", Data: welcomeData})
		if err := conn.Write(r.Context(), websocket.MessageText, welcome); err != nil {
			return
		}

		// Keep the connection open without reading control frames, so Ping cannot receive Pong.
		<-time.After(500 * time.Millisecond)
	}))
	defer server.Close()

	serverURL, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	connection, err := connect(context.Background(), Config{
		WorkerID: "worker-heartbeat-test", ControllerURL: serverURL, Credential: "test-token", Version: "test", Concurrency: 1,
	}, server.Client())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}

	started := time.Now()
	err = connection.Run(context.Background(), nil)
	if err == nil || !strings.Contains(err.Error(), "controller transport ping failed") {
		t.Fatalf("Run error = %v, want controller transport ping failure", err)
	}
	if elapsed := time.Since(started); elapsed > 400*time.Millisecond {
		t.Fatalf("heartbeat timeout took %s, want it to fire promptly", elapsed)
	}
}
