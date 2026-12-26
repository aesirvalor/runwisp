// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

func newManagerTestConnection(t *testing.T) (*Connection, <-chan workerprotocol.WorkerEnvelope) {
	t.Helper()
	received := make(chan workerprotocol.WorkerEnvelope, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close(websocket.StatusNormalClosure, "")
		for {
			_, frame, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			var envelope workerprotocol.WorkerEnvelope
			if json.Unmarshal(frame, &envelope) != nil {
				return
			}
			received <- envelope
		}
	}))
	t.Cleanup(server.Close)
	wsURL := "ws" + strings.TrimPrefix(server.URL, "http")
	client, _, err := websocket.Dial(context.Background(), wsURL, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close(websocket.StatusNormalClosure, "test complete") })
	return &Connection{Conn: client, BootID: "manager-test-boot"}, received
}

func nextManagerMessage(t *testing.T, messages <-chan workerprotocol.WorkerEnvelope) workerprotocol.WorkerEnvelope {
	t.Helper()
	select {
	case message := <-messages:
		return message
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for worker execution message")
		return workerprotocol.WorkerEnvelope{}
	}
}

func nextManagerLifecycleMessage(t *testing.T, messages <-chan workerprotocol.WorkerEnvelope) workerprotocol.WorkerEnvelope {
	t.Helper()
	for {
		message := nextManagerMessage(t, messages)
		if message.Type != "execution:heartbeat" {
			return message
		}
	}
}

func nextManagerMessageType(t *testing.T, messages <-chan workerprotocol.WorkerEnvelope, want string) workerprotocol.WorkerEnvelope {
	t.Helper()
	for {
		message := nextManagerMessage(t, messages)
		if message.Type == want {
			return message
		}
		if message.Type != "execution:heartbeat" {
			t.Fatalf("unexpected worker message %q while waiting for %q", message.Type, want)
		}
	}
}

func TestManagerExecutesBashAndPersistsOutput(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-1", TaskID: "task-1", TaskName: "Output test",
		Script: "printf 'worker-output'",
	}
	payload, _ := json.Marshal(dispatch)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatalf("dispatch: %v", err)
	}

	seen := map[string]bool{}
	for !seen["execution:completed"] {
		message := nextManagerMessage(t, messages)
		seen[message.Type] = true
		if message.Type == "execution:output" {
			var output workerprotocol.WorkerExecutionOutput
			if err := json.Unmarshal(message.Data, &output); err != nil {
				t.Fatal(err)
			}
			if output.RunID != dispatch.RunID || output.Data != "worker-output" || output.Stream != workerprotocol.StreamStdout {
				t.Fatalf("unexpected output: %+v", output)
			}
		}
	}
	if !seen["execution:accepted"] || !seen["execution:started"] || !seen["execution:heartbeat"] || !seen["execution:output"] {
		t.Fatalf("missing lifecycle/heartbeat/output messages: %+v", seen)
	}
	record, err := store.GetRun(context.Background(), dispatch.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if record.Status != RunStatusSucceeded || record.LastOutputSequence != 0 {
		t.Fatalf("unexpected completed run: %+v", record)
	}
	chunks, err := store.ListPendingOutput(context.Background(), dispatch.RunID, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(chunks) != 1 || string(chunks[0].Data) != "worker-output" {
		t.Fatalf("unexpected durable output: %+v", chunks)
	}
}

func TestManagerRejectsNewDispatchWhenCapacityIsFull(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	first := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-active", TaskID: "task-1", TaskName: "Long run", Script: "sleep 30",
	}
	payload, _ := json.Marshal(first)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	if message := nextManagerMessage(t, messages); message.Type != "execution:accepted" {
		t.Fatalf("first response = %q, want accepted", message.Type)
	}
	if message := nextManagerMessage(t, messages); message.Type != "execution:started" {
		t.Fatalf("second response = %q, want started", message.Type)
	}

	// A duplicate of the active run is idempotent and does not consume a
	// second slot, even while the worker is otherwise at capacity.
	duplicatePayload, _ := json.Marshal(first)
	if err := conn.handleExecutionDispatch(context.Background(), duplicatePayload); err != nil {
		t.Fatalf("duplicate active dispatch: %v", err)
	}
	if message := nextManagerLifecycleMessage(t, messages); message.Type != "execution:started" {
		t.Fatalf("duplicate response = %q, want existing started state", message.Type)
	}

	second := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-rejected", TaskID: "task-2", TaskName: "Queued run", Script: "true",
	}
	payload, _ = json.Marshal(second)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	rejected := nextManagerLifecycleMessage(t, messages)
	if rejected.Type != "execution:rejected" {
		t.Fatalf("response = %q, want rejected", rejected.Type)
	}
	var response workerprotocol.WorkerExecutionRejected
	if err := json.Unmarshal(rejected.Data, &response); err != nil {
		t.Fatal(err)
	}
	if response.Code != "worker_busy" {
		t.Fatalf("rejection code = %q, want worker_busy", response.Code)
	}
	if _, err := store.GetRun(context.Background(), second.RunID); err != ErrRunNotFound {
		t.Fatalf("busy dispatch was persisted: %v", err)
	}

	if !manager.Cancel(first.RunID) {
		t.Fatal("active execution was not cancellable")
	}
	completed := nextManagerMessage(t, messages)
	if completed.Type != "execution:completed" {
		t.Fatalf("cancel result = %q, want completed", completed.Type)
	}
	record, err := store.GetRun(context.Background(), first.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if record.Status != RunStatusCancelled {
		t.Fatalf("status = %q, want cancelled", record.Status)
	}
}

func TestManagerRejectsInvalidDispatchOrigin(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "invalid-origin-run", TaskID: "task-invalid-origin",
		TaskName: "Invalid origin", Script: "true",
		Origin: workerprotocol.DispatchOrigin("unexpected"),
	}
	payload, err := json.Marshal(dispatch)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatalf("dispatch with invalid origin: %v", err)
	}
	message := nextManagerLifecycleMessage(t, messages)
	if message.Type != "execution:rejected" {
		t.Fatalf("response = %q, want execution:rejected", message.Type)
	}
	var rejected workerprotocol.WorkerExecutionRejected
	if err := json.Unmarshal(message.Data, &rejected); err != nil {
		t.Fatal(err)
	}
	if rejected.Code != "invalid_dispatch_origin" {
		t.Fatalf("rejection code = %q, want invalid_dispatch_origin", rejected.Code)
	}
	if _, err := store.GetRun(context.Background(), dispatch.RunID); err != ErrRunNotFound {
		t.Fatalf("invalid-origin run was persisted: %v", err)
	}
}

func TestManagerAllowsManualDispatchBeyondScheduledCapacity(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	for _, runID := range []string{"manual-run-one", "manual-run-two"} {
		dispatch := workerprotocol.WorkerExecutionDispatch{
			RunID: runID, Origin: workerprotocol.DispatchOriginManual,
			TaskID: "task-" + runID, TaskName: "Manual run", Script: "sleep 30",
		}
		payload, _ := json.Marshal(dispatch)
		if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
			t.Fatalf("manual dispatch %s: %v", runID, err)
		}
		if message := nextManagerMessageType(t, messages, "execution:accepted"); message.Type != "execution:accepted" {
			t.Fatalf("dispatch %s response = %q, want accepted", runID, message.Type)
		}
		if message := nextManagerMessageType(t, messages, "execution:started"); message.Type != "execution:started" {
			t.Fatalf("dispatch %s second response = %q, want started", runID, message.Type)
		}
	}
	if got := manager.ActiveCount(); got != 2 {
		t.Fatalf("active executions = %d, want 2 despite scheduled capacity 1", got)
	}
	if !manager.Cancel("manual-run-one") || !manager.Cancel("manual-run-two") {
		t.Fatal("both manual executions should be cancellable")
	}
}

func TestManagerShutdownMarksActiveExecutionInterrupted(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-shutdown", TaskID: "task-1", TaskName: "Shutdown test", Script: "sleep 30",
	}
	payload, _ := json.Marshal(dispatch)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	if message := nextManagerMessage(t, messages); message.Type != "execution:accepted" {
		t.Fatalf("first message = %q, want accepted", message.Type)
	}
	if message := nextManagerMessage(t, messages); message.Type != "execution:started" {
		t.Fatalf("second message = %q, want started", message.Type)
	}

	manager.Close()
	record, err := store.GetRun(context.Background(), dispatch.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if record.Status != RunStatusInterrupted {
		t.Fatalf("shutdown status = %q, want interrupted", record.Status)
	}
}

func TestManagerReplaysOutputAndCompletionAfterSessionReconnect(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()

	firstConn, firstMessages := newManagerTestConnection(t)
	firstConn.Manager, firstConn.RunStore = manager, store
	manager.AttachSession(firstConn)
	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-reconnect", TaskID: "task-1", TaskName: "Reconnect test",
		Script: "sleep 0.1; printf 'offline-output'",
	}
	payload, _ := json.Marshal(dispatch)
	if err := firstConn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	if message := nextManagerMessage(t, firstMessages); message.Type != "execution:accepted" {
		t.Fatalf("first message = %q, want accepted", message.Type)
	}
	if message := nextManagerMessage(t, firstMessages); message.Type != "execution:started" {
		t.Fatalf("second message = %q, want started", message.Type)
	}
	manager.DetachSession(firstConn)

	deadline := time.Now().Add(5 * time.Second)
	for {
		record, err := store.GetRun(context.Background(), dispatch.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if isTerminalRunStatus(record.Status) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("execution did not finish while controller was disconnected")
		}
		time.Sleep(10 * time.Millisecond)
	}

	secondConn, secondMessages := newManagerTestConnection(t)
	manager.AttachSession(secondConn)
	if err := manager.ReplayPendingOutput(context.Background(), secondConn); err != nil {
		t.Fatalf("replay output: %v", err)
	}
	if err := manager.ReplayCompleted(context.Background(), secondConn); err != nil {
		t.Fatalf("replay completion: %v", err)
	}

	seenOutput, seenCompletion := false, false
	for !seenOutput || !seenCompletion {
		message := nextManagerMessage(t, secondMessages)
		switch message.Type {
		case "execution:output":
			var output workerprotocol.WorkerExecutionOutput
			if err := json.Unmarshal(message.Data, &output); err != nil {
				t.Fatal(err)
			}
			if output.Data != "offline-output" || output.Sequence != 0 {
				t.Fatalf("unexpected replayed output: %+v", output)
			}
			seenOutput = true
		case "execution:completed":
			var completed workerprotocol.WorkerExecutionCompleted
			if err := json.Unmarshal(message.Data, &completed); err != nil {
				t.Fatal(err)
			}
			if completed.RunID != dispatch.RunID || completed.Status != workerprotocol.StatusSucceeded {
				t.Fatalf("unexpected replayed completion: %+v", completed)
			}
			seenCompletion = true
		}
	}
}

func TestManagerEnforcesTaskTimeout(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-timeout", TaskID: "task-1", TaskName: "Timeout test",
		Script: "sleep 30", TimeoutMs: 100,
	}
	payload, _ := json.Marshal(dispatch)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatal(err)
	}

	seenCompletion := false
	for !seenCompletion {
		message := nextManagerMessage(t, messages)
		if message.Type == "execution:completed" {
			var completed workerprotocol.WorkerExecutionCompleted
			if err := json.Unmarshal(message.Data, &completed); err != nil {
				t.Fatal(err)
			}
			if completed.Status != workerprotocol.StatusTimedOut {
				t.Fatalf("completion status = %q, want timed_out", completed.Status)
			}
			if !strings.Contains(completed.Error, "task timeout exceeded") {
				t.Fatalf("completion error = %q, want task timeout reason", completed.Error)
			}
			seenCompletion = true
		}
	}
	record, err := store.GetRun(context.Background(), dispatch.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if record.Status != RunStatusTimedOut {
		t.Fatalf("stored status = %q, want timed_out", record.Status)
	}
}

func TestManagerReplaysDurableCompletionAfterWorkerRestart(t *testing.T) {
	ctx := context.Background()
	path := t.TempDir() + "/worker.db"
	store, err := OpenRunStore(path)
	if err != nil {
		t.Fatal(err)
	}
	_, _, err = store.AcceptRun(ctx, "restart-completion", "task-1", "restart test", "boot-old", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := store.MarkRunCompleted(ctx, "restart-completion", RunStatusInterrupted, time.Now(), nil, "worker restarted", -1); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen as a new Worker process. The terminal record remains pending.
	store, err = OpenRunStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(ctx, store, "boot-new", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()

	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	if err := manager.ReplayCompleted(ctx, conn); err != nil {
		t.Fatal(err)
	}
	message := nextManagerMessage(t, messages)
	if message.Type != "execution:accepted" {
		t.Fatalf("first replay message = %q, want execution:accepted", message.Type)
	}
	var accepted workerprotocol.WorkerExecutionAccepted
	if err := json.Unmarshal(message.Data, &accepted); err != nil {
		t.Fatal(err)
	}
	if accepted.RunID != "restart-completion" || accepted.TaskID != "task-1" {
		t.Fatalf("unexpected replayed acceptance: %+v", accepted)
	}
	message = nextManagerMessage(t, messages)
	if message.Type != "execution:completed" {
		t.Fatalf("second replay message = %q, want execution:completed", message.Type)
	}
	var completed workerprotocol.WorkerExecutionCompleted
	if err := json.Unmarshal(message.Data, &completed); err != nil {
		t.Fatal(err)
	}
	if completed.RunID != "restart-completion" || completed.Status != workerprotocol.StatusInterrupted {
		t.Fatalf("unexpected replayed completion: %+v", completed)
	}

	ackData, err := json.Marshal(workerprotocol.WorkerExecutionCompletedAck{RunID: completed.RunID, TaskID: completed.TaskID})
	if err != nil {
		t.Fatal(err)
	}
	ackFrame, err := json.Marshal(workerprotocol.WorkerEnvelope{Type: "execution:completed:ack", Data: ackData})
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.handleControllerMessage(ctx, ackFrame); err != nil {
		t.Fatal(err)
	}
	pending, err := store.ListPendingCompletions(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("pending completions after ACK = %d, want 0", len(pending))
	}
}

func TestManagerFlushesSmallOutputOnInterval(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-batched", TaskID: "task-1", TaskName: "Batched output",
		Script: "printf 'buffered-output'; sleep 3",
	}
	payload, _ := json.Marshal(dispatch)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"execution:accepted", "execution:started"} {
		if message := nextManagerMessage(t, messages); message.Type != want {
			t.Fatalf("message = %q, want %q", message.Type, want)
		}
	}

	// The command remains alive, so this output can only arrive through the
	// periodic batch flush rather than the final EOF flush.
	message := nextManagerLifecycleMessage(t, messages)
	if message.Type != "execution:output" {
		t.Fatalf("message = %q, want execution:output", message.Type)
	}
	var output workerprotocol.WorkerExecutionOutput
	if err := json.Unmarshal(message.Data, &output); err != nil {
		t.Fatal(err)
	}
	if output.Data != "buffered-output" || output.Sequence != 0 {
		t.Fatalf("unexpected batched output: %+v", output)
	}

	if !manager.Cancel(dispatch.RunID) {
		t.Fatal("execution was not cancellable")
	}
	for {
		message = nextManagerMessage(t, messages)
		if message.Type == "execution:completed" {
			break
		}
	}
}

func TestManagerFlushesOutputWhenBufferReachesThreshold(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-output-threshold", TaskID: "task-1", TaskName: "Output threshold",
		Script: "printf '%16384s' '' | tr ' ' x; sleep 3",
	}
	payload, _ := json.Marshal(dispatch)
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"execution:accepted", "execution:started"} {
		if message := nextManagerMessage(t, messages); message.Type != want {
			t.Fatalf("message = %q, want %q", message.Type, want)
		}
	}

	message := nextManagerLifecycleMessage(t, messages)
	if message.Type != "execution:output" {
		t.Fatalf("message = %q, want execution:output", message.Type)
	}
	var output workerprotocol.WorkerExecutionOutput
	if err := json.Unmarshal(message.Data, &output); err != nil {
		t.Fatal(err)
	}
	if len(output.Data) < outputFlushThreshold {
		t.Fatalf("threshold flush contained %d bytes, want at least %d", len(output.Data), outputFlushThreshold)
	}

	if !manager.Cancel(dispatch.RunID) {
		t.Fatal("execution was not cancellable")
	}
	for {
		message = nextManagerMessage(t, messages)
		if message.Type == "execution:completed" {
			break
		}
	}
}

func TestManagerAllowsConfiguredConcurrentExecutions(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 2)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	dispatches := []workerprotocol.WorkerExecutionDispatch{
		{RunID: "manager-run-concurrent-1", TaskID: "task-1", TaskName: "Concurrent run one", Script: "sleep 30"},
		{RunID: "manager-run-concurrent-2", TaskID: "task-2", TaskName: "Concurrent run two", Script: "sleep 30"},
	}
	for _, dispatch := range dispatches {
		payload, err := json.Marshal(dispatch)
		if err != nil {
			t.Fatal(err)
		}
		if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
			t.Fatalf("dispatch %q: %v", dispatch.RunID, err)
		}
		for _, want := range []string{"execution:accepted", "execution:started"} {
			message := nextManagerLifecycleMessage(t, messages)
			if message.Type != want {
				t.Fatalf("dispatch %q response = %q, want %q", dispatch.RunID, message.Type, want)
			}
		}
	}
	if got := manager.ActiveCount(); got != 2 {
		t.Fatalf("active execution count = %d, want 2", got)
	}

	third := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-concurrent-rejected", TaskID: "task-3",
		TaskName: "Over capacity", Script: "true",
	}
	payload, err := json.Marshal(third)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatalf("dispatch over capacity: %v", err)
	}
	rejected := nextManagerLifecycleMessage(t, messages)
	if rejected.Type != "execution:rejected" {
		t.Fatalf("third dispatch response = %q, want rejected", rejected.Type)
	}
	var response workerprotocol.WorkerExecutionRejected
	if err := json.Unmarshal(rejected.Data, &response); err != nil {
		t.Fatal(err)
	}
	if response.Code != "worker_busy" {
		t.Fatalf("rejection code = %q, want worker_busy", response.Code)
	}
	if _, err := store.GetRun(context.Background(), third.RunID); err != ErrRunNotFound {
		t.Fatalf("over-capacity run was persisted: %v", err)
	}
	if got := manager.ActiveCount(); got != 2 {
		t.Fatalf("active execution count after rejection = %d, want 2", got)
	}

	for _, dispatch := range dispatches {
		if !manager.Cancel(dispatch.RunID) {
			t.Fatalf("execution %q was not cancellable", dispatch.RunID)
		}
	}
	completed := make(map[string]bool, len(dispatches))
	for len(completed) < len(dispatches) {
		message := nextManagerLifecycleMessage(t, messages)
		if message.Type != "execution:completed" {
			t.Fatalf("cancellation response = %q, want completed", message.Type)
		}
		var result workerprotocol.WorkerExecutionCompleted
		if err := json.Unmarshal(message.Data, &result); err != nil {
			t.Fatal(err)
		}
		if result.Status != workerprotocol.StatusCancelled {
			t.Fatalf("execution %q status = %q, want cancelled", result.RunID, result.Status)
		}
		completed[result.RunID] = true
	}
	for _, dispatch := range dispatches {
		record, err := store.GetRun(context.Background(), dispatch.RunID)
		if err != nil {
			t.Fatal(err)
		}
		if record.Status != RunStatusCancelled {
			t.Fatalf("execution %q stored status = %q, want cancelled", dispatch.RunID, record.Status)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for manager.ActiveCount() != 0 {
		if time.Now().After(deadline) {
			t.Fatal("active executions were not cleaned up")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestManagerContinuesExecutionAndLiveOutputWhenSQLiteFails(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()

	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-storage-failure", TaskID: "task-storage-failure",
		TaskName: "Storage failure", Script: "sleep 0.2; printf 'live-output'; sleep 0.2",
	}
	payload, err := json.Marshal(dispatch)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"execution:accepted", "execution:started"} {
		if message := nextManagerLifecycleMessage(t, messages); message.Type != want {
			t.Fatalf("message = %q, want %q", message.Type, want)
		}
	}

	// Simulate a persistent SQLite failure while the child is already running.
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	seenOutput, seenCompletion := false, false
	for !seenOutput || !seenCompletion {
		message := nextManagerLifecycleMessage(t, messages)
		switch message.Type {
		case "execution:output":
			var output workerprotocol.WorkerExecutionOutput
			if err := json.Unmarshal(message.Data, &output); err != nil {
				t.Fatal(err)
			}
			if output.RunID != dispatch.RunID || output.Data != "live-output" || output.Sequence != 0 {
				t.Fatalf("unexpected live output after storage failure: %+v", output)
			}
			if err := manager.AcknowledgeOutput(context.Background(), dispatch.RunID, output.Sequence); err != nil {
				t.Fatalf("acknowledge live-only output after storage failure: %v", err)
			}
			seenOutput = true
		case "execution:completed":
			var completed workerprotocol.WorkerExecutionCompleted
			if err := json.Unmarshal(message.Data, &completed); err != nil {
				t.Fatal(err)
			}
			if completed.Status != workerprotocol.StatusSucceeded || completed.LastOutputSequence != 0 {
				t.Fatalf("execution did not complete successfully after storage failure: %+v", completed)
			}
			seenCompletion = true
		}
	}
	if err := manager.AcknowledgeOutput(context.Background(), dispatch.RunID, 0); err != nil {
		t.Fatalf("acknowledge volatile output after execution completion: %v", err)
	}
	deadline := time.Now().Add(time.Second)
	for manager.ActiveCount() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	if active := manager.ActiveCount(); active != 0 {
		t.Fatalf("execution remained active after completion (active=%d)", active)
	}
}

func TestManagerReportsValidationFailureAsGenericCompletedRun(t *testing.T) {
	store, err := OpenRunStore(t.TempDir() + "/worker.db")
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	manager, err := NewManager(context.Background(), store, "manager-test-boot", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer manager.Close()
	conn, messages := newManagerTestConnection(t)
	conn.Manager, conn.RunStore = manager, store
	manager.AttachSession(conn)

	marker := t.TempDir() + "/must-not-exist"
	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: "manager-run-validation-failed", TaskID: "task-validation",
		TaskName: "Validation failure", Script: "sudo touch " + marker,
	}
	payload, err := json.Marshal(dispatch)
	if err != nil {
		t.Fatal(err)
	}
	if err := conn.handleExecutionDispatch(context.Background(), payload); err != nil {
		t.Fatalf("dispatch: %v", err)
	}

	accepted := nextManagerMessage(t, messages)
	if accepted.Type != "execution:accepted" {
		t.Fatalf("first message = %q, want execution:accepted", accepted.Type)
	}
	completedMessage := nextManagerMessage(t, messages)
	if completedMessage.Type != "execution:completed" {
		t.Fatalf("second message = %q, want execution:completed", completedMessage.Type)
	}
	var completed workerprotocol.WorkerExecutionCompleted
	if err := json.Unmarshal(completedMessage.Data, &completed); err != nil {
		t.Fatal(err)
	}
	if completed.Status != workerprotocol.StatusFailed || completed.Error != "reported!" {
		t.Fatalf("unexpected validation completion: %+v", completed)
	}
	if completed.LastOutputSequence != -1 {
		t.Fatalf("last output sequence = %d, want -1", completed.LastOutputSequence)
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("rejected script created marker file; stat error = %v", err)
	}
	record, err := store.GetRun(context.Background(), dispatch.RunID)
	if err != nil {
		t.Fatal(err)
	}
	if record.Status != RunStatusFailed || record.Error != "reported!" || record.StartedAt != nil {
		t.Fatalf("unexpected durable validation-failure record: %+v", record)
	}
	pending, err := store.ListPendingCompletions(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 1 || pending[0].RunID != dispatch.RunID || pending[0].Error != "reported!" {
		t.Fatalf("validation completion was not retained in the durable outbox: %+v", pending)
	}

	replayConn, replayMessages := newManagerTestConnection(t)
	manager.AttachSession(replayConn)
	if err := manager.ReplayCompleted(context.Background(), replayConn); err != nil {
		t.Fatalf("replay validation completion: %v", err)
	}
	if message := nextManagerMessage(t, replayMessages); message.Type != "execution:accepted" {
		t.Fatalf("first replay message = %q, want execution:accepted", message.Type)
	}
	replayed := nextManagerMessage(t, replayMessages)
	if replayed.Type != "execution:completed" {
		t.Fatalf("second replay message = %q, want execution:completed", replayed.Type)
	}
	var replayedCompletion workerprotocol.WorkerExecutionCompleted
	if err := json.Unmarshal(replayed.Data, &replayedCompletion); err != nil {
		t.Fatal(err)
	}
	if replayedCompletion.Error != "reported!" || replayedCompletion.Status != workerprotocol.StatusFailed {
		t.Fatalf("unexpected replayed validation completion: %+v", replayedCompletion)
	}
}
