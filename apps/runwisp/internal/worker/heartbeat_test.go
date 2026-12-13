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

func TestRunSendsHeartbeatAnswersPingAndGoodbye(t *testing.T) {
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

	for heartbeatIndex := 0; heartbeatIndex < 2; heartbeatIndex++ {
			_, heartbeatFrame, err := conn.Read(r.Context())
			if err != nil {
				serverDone <- err
				return
			}
			var heartbeatEnvelope workerprotocol.WorkerEnvelope
			if err := json.Unmarshal(heartbeatFrame, &heartbeatEnvelope); err != nil {
				serverDone <- err
				return
			}
			if heartbeatEnvelope.Type != "worker:heartbeat" {
				serverDone <- errors.New("expected initial/reconciled worker heartbeat")
				return
			}
			var heartbeat workerprotocol.WorkerHeartbeat
			if err := json.Unmarshal(heartbeatEnvelope.Data, &heartbeat); err != nil {
				serverDone <- err
				return
			}
			if heartbeat.BootID == "" || heartbeat.Capacity != 3 || heartbeat.ActiveCount != 1 || len(heartbeat.ActiveExecutions) != 1 {
				serverDone <- errors.New("heartbeat inventory/capacity did not match")
				return
			}
		}

		pingData, _ := json.Marshal(workerprotocol.ControllerPing{Nonce: "nonce-abc", SentAtMs: time.Now().UnixMilli()})
		ping, _ := json.Marshal(workerprotocol.WorkerEnvelope{Type: "controller:ping", Data: pingData})
		if err := conn.Write(r.Context(), websocket.MessageText, ping); err != nil {
			serverDone <- err
			return
		}
		_, pongFrame, err := conn.Read(r.Context())
		if err != nil {
			serverDone <- err
			return
		}
		var pongEnvelope workerprotocol.WorkerEnvelope
		if err := json.Unmarshal(pongFrame, &pongEnvelope); err != nil {
			serverDone <- err
			return
		}
		if pongEnvelope.Type != "worker:pong" {
			serverDone <- errors.New("controller ping was not answered with worker:pong")
			return
		}
		var pong workerprotocol.WorkerPong
		if err := json.Unmarshal(pongEnvelope.Data, &pong); err != nil {
			serverDone <- err
			return
		}
		if pong.Nonce != "nonce-abc" || pong.SentAtMs <= 0 {
			serverDone <- errors.New("pong did not echo nonce or timestamp")
			return
		}
		close(pongDone)

		_, goodbyeFrame, err := conn.Read(r.Context())
		if err != nil {
			serverDone <- err
			return
		}
		var goodbyeEnvelope workerprotocol.WorkerEnvelope
		if err := json.Unmarshal(goodbyeFrame, &goodbyeEnvelope); err != nil {
			serverDone <- err
			return
		}
		if goodbyeEnvelope.Type != "worker:goodbye" {
			serverDone <- errors.New("shutdown did not send worker:goodbye")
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

	// Wait until the server has received and validated the pong before shutting down.
	select {
	case <-pongDone:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for worker:pong")
	}
	cancel()
	if err := <-runDone; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run error = %v, want context.Canceled", err)
	}
	if err := <-serverDone; err != nil {
		t.Fatalf("server session: %v", err)
	}
}


func TestRunDetectsUnresponsiveController(t *testing.T) {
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

		// Keep the connection open but deliberately never send controller:ping.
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
	if err == nil || !strings.Contains(err.Error(), "controller heartbeat timeout") {
		t.Fatalf("Run error = %v, want controller heartbeat timeout", err)
	}
	if elapsed := time.Since(started); elapsed > 400*time.Millisecond {
		t.Fatalf("heartbeat timeout took %s, want it to fire promptly", elapsed)
	}
}
