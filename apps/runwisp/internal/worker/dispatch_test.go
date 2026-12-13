// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

func newDispatchTestConnection(t *testing.T, store *RunStore, messages int) (*Connection, <-chan workerprotocol.WorkerEnvelope) {
	t.Helper()
	received := make(chan workerprotocol.WorkerEnvelope, messages)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		for i := 0; i < messages; i++ {
			_, frame, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var envelope workerprotocol.WorkerEnvelope
			if err := json.Unmarshal(frame, &envelope); err != nil {
				return
			}
			received <- envelope
		}
	}))
	t.Cleanup(server.Close)

	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	client, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatalf("dial test WebSocket: %v", err)
	}
	t.Cleanup(func() { _ = client.Close(websocket.StatusNormalClosure, "test complete") })
	return &Connection{Conn: client, BootID: "boot-test", RunStore: store}, received
}

func readDispatchResponse(t *testing.T, responses <-chan workerprotocol.WorkerEnvelope) workerprotocol.WorkerEnvelope {
	t.Helper()
	select {
	case response := <-responses:
		return response
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for dispatch response")
		return workerprotocol.WorkerEnvelope{}
	}
}

func TestDispatchPersistsBeforeAcceptingAndDuplicateIsIdempotent(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	conn, responses := newDispatchTestConnection(t, store, 2)
	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "run-1", TaskID: "task-1", TaskName: "Backup",
		Script: "echo first", WorkingDirectory: "/tmp", TimeoutMs: 1000,
	}
	payload, _ := json.Marshal(dispatch)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatalf("handle first dispatch: %v", err)
	}
	first := readDispatchResponse(t, responses)
	if first.Type != "execution:accepted" {
		t.Fatalf("first response type = %q, want execution:accepted", first.Type)
	}
	record, err := store.GetRun(context.Background(), "run-1")
	if err != nil {
		t.Fatalf("get persisted run: %v", err)
	}
	if record.TaskID != dispatch.TaskID || record.TaskName != dispatch.TaskName || record.Status != RunStatusAccepted {
		t.Fatalf("unexpected persisted run: %+v", record)
	}

	// A duplicate with different script content must not overwrite or launch it.
	dispatch.Script = "echo changed"
	payload, _ = json.Marshal(dispatch)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatalf("handle duplicate dispatch: %v", err)
	}
	second := readDispatchResponse(t, responses)
	if second.Type != "execution:accepted" {
		t.Fatalf("duplicate response type = %q, want execution:accepted", second.Type)
	}
	var firstAccepted, secondAccepted workerprotocol.WorkerExecutionAccepted
	if err := json.Unmarshal(first.Data, &firstAccepted); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(second.Data, &secondAccepted); err != nil {
		t.Fatal(err)
	}
	if firstAccepted.AcceptedAtMs != secondAccepted.AcceptedAtMs {
		t.Fatalf("duplicate acceptance timestamp changed: %d != %d", firstAccepted.AcceptedAtMs, secondAccepted.AcceptedAtMs)
	}
}

func TestDispatchRejectsRunIDConflict(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	_, _, err = store.AcceptRun(context.Background(), "run-conflict", "task-original", "Original", "boot-test", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	conn, responses := newDispatchTestConnection(t, store, 1)
	payload, _ := json.Marshal(workerprotocol.WorkerExecutionDispatch{
		RunID: "run-conflict", TaskID: "task-other", TaskName: "Other", Script: "true",
	})
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatalf("handle conflicting dispatch: %v", err)
	}
	response := readDispatchResponse(t, responses)
	if response.Type != "execution:rejected" {
		t.Fatalf("response type = %q, want execution:rejected", response.Type)
	}
	var rejected workerprotocol.WorkerExecutionRejected
	if err := json.Unmarshal(response.Data, &rejected); err != nil {
		t.Fatal(err)
	}
	if rejected.Code != "run_id_conflict" {
		t.Fatalf("rejection code = %q, want run_id_conflict", rejected.Code)
	}
}

func TestDispatchRejectsInvalidPayloadWithoutPersisting(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	conn, responses := newDispatchTestConnection(t, store, 1)
	payload, _ := json.Marshal(workerprotocol.WorkerExecutionDispatch{
		RunID: "run-invalid", TaskID: "task-1", TaskName: "Backup", Script: "",
	})
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatalf("handle invalid dispatch: %v", err)
	}
	response := readDispatchResponse(t, responses)
	if response.Type != "execution:rejected" {
		t.Fatalf("response type = %q, want execution:rejected", response.Type)
	}
	if _, err := store.GetRun(context.Background(), "run-invalid"); err != ErrRunNotFound {
		t.Fatalf("invalid dispatch persisted, GetRun error = %v", err)
	}
}
