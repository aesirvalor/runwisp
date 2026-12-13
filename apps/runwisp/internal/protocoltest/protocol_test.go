// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package protocoltest

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/protocol"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

func roundTripJSON[T any](t *testing.T, input T) T {
	t.Helper()

	encoded, err := json.Marshal(input)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}

	var output T
	if err := json.Unmarshal(encoded, &output); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}

	if !reflect.DeepEqual(input, output) {
		t.Fatalf("JSON round trip changed value:\n got: %#v\nwant: %#v", output, input)
	}
	return output
}

func TestStationResultPayloadRoundTrip(t *testing.T) {
	input := protocol.TasksSyncResult{
		Added:   2,
		Updated: 3,
		Removed: 1,
		Total:   8,
	}

	roundTripJSON(t, input)
}

func TestStationEnvelopePayloadRoundTrip(t *testing.T) {
	input := protocol.Envelope{
		Type:    "result",
		ID:      "result-1",
		ReplyTo: "tasks-sync-1",
		Data:    json.RawMessage(`{"added":2,"updated":3,"removed":1,"total":8}`),
	}

	got := roundTripJSON(t, input)

	var payload protocol.TasksSyncResult
	if err := json.Unmarshal(got.Data, &payload); err != nil {
		t.Fatalf("unmarshal envelope data: %v", err)
	}
	if want := (protocol.TasksSyncResult{Added: 2, Updated: 3, Removed: 1, Total: 8}); !reflect.DeepEqual(payload, want) {
		t.Fatalf("decoded Station payload = %#v, want %#v", payload, want)
	}
}

func TestWorkerHelloRoundTrip(t *testing.T) {
	input := workerprotocol.WorkerHello{
		WorkerID:     "worker-postgresbackup-cluster1",
		BootID:       "boot-123",
		Version:      "1.0.0",
		Os:           "linux",
		Arch:         "amd64",
		Host:         "worker-01",
		Concurrency:  4,
		Capabilities: []string{"shell", "http"},
	}

	roundTripJSON(t, input)
}

func TestWorkerHeartbeatRoundTrip(t *testing.T) {
	input := workerprotocol.WorkerHeartbeat{
		BootID:      "boot-123",
		SentAtMs:    1_765_000_000_000,
		ActiveCount: 1,
		Capacity:    4,
		ActiveExecutions: []workerprotocol.WorkerExecutionRef{
			{ExecutionID: "execution-123", Status: "running"},
		},
	}

	roundTripJSON(t, input)
}

func TestWorkerEnvelopePayloadRoundTrip(t *testing.T) {
	input := workerprotocol.WorkerEnvelope{
		Type: "worker:hello",
		ID:   "hello-1",
		Data: json.RawMessage(`{"bootId":"boot-123","version":"1.0.0","os":"linux","arch":"amd64","concurrency":4,"capabilities":["shell"]}`),
	}

	got := roundTripJSON(t, input)

	var payload workerprotocol.WorkerHello
	if err := json.Unmarshal(got.Data, &payload); err != nil {
		t.Fatalf("unmarshal worker envelope data: %v", err)
	}
	if payload.BootID != "boot-123" || payload.Concurrency != 4 || len(payload.Capabilities) != 1 || payload.Capabilities[0] != "shell" {
		t.Fatalf("decoded WorkerHello payload = %#v", payload)
	}
}
