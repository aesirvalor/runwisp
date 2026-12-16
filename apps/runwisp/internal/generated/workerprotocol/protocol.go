// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later
//
// Code generated from packages/asyncapi/asyncapi.yaml; DO NOT EDIT.

package workerprotocol

import (
	"encoding/json"
)

// One JSON text frame. Worker credentials are carried only in the authenticated WSS upgrade request.
type WorkerEnvelope struct {
	Type    string          `json:"type"`
	ID      string          `json:"id,omitzero"`
	ReplyTo string          `json:"replyTo,omitzero"`
	Error   *WorkerError    `json:"error,omitzero"`
	Data    json.RawMessage `json:"data,omitzero"`
}

type WorkerError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// First frame after the authenticated WebSocket upgrade. workerId names
// a profile pre-registered by the Controller and must match the identity
// bound to the bearer credential. bootId is generated once per worker
// process start, not persisted across restarts.
type WorkerHello struct {
	WorkerID     string   `json:"workerId"`
	BootID       string   `json:"bootId"`
	Version      string   `json:"version"`
	Os           string   `json:"os"`
	Arch         string   `json:"arch"`
	Host         string   `json:"host,omitzero"`
	Concurrency  int      `json:"concurrency"`
	Capabilities []string `json:"capabilities"`
}

// heartbeatIntervalMs is the cadence for worker:heartbeat and
// controller:ping. The controller sends controller:ping at least once
// per interval; the worker replies with worker:pong. The worker closes
// and reconnects if it receives no controller message within
// heartbeatTimeoutMs. The controller independently marks the worker
// offline if it receives no worker heartbeat within that timeout.
type ControllerWelcome struct {
	WorkerID            string `json:"workerId"`
	SessionID           string `json:"sessionId"`
	HeartbeatIntervalMs int    `json:"heartbeatIntervalMs"`
	HeartbeatTimeoutMs  int    `json:"heartbeatTimeoutMs"`
	MaxFrameBytes       int    `json:"maxFrameBytes"`
	ServerTimeMs        int64  `json:"serverTimeMs"`
}

// Legacy v1 periodic heartbeat retained for compatibility with older
// workers. Current workers send one worker:session:ready inventory after
// replay instead of periodic application-level connection heartbeats.
type WorkerHeartbeat struct {
	BootID           string               `json:"bootId"`
	SentAtMs         int64                `json:"sentAtMs"`
	ActiveCount      int                  `json:"activeCount"`
	Capacity         int                  `json:"capacity"`
	ActiveExecutions []WorkerExecutionRef `json:"activeExecutions"`
}

// One-time inventory sent after the worker has replayed its pending
// lifecycle, output, and completion messages for this session. This is
// the reconciliation barrier. A matching bootId means the worker
// process survived the disconnect; a changed bootId means unresolved
// prior runs may have been interrupted. This message is not periodic.
type WorkerSessionReady struct {
	BootID           string               `json:"bootId"`
	SentAtMs         int64                `json:"sentAtMs"`
	ActiveCount      int                  `json:"activeCount"`
	Capacity         int                  `json:"capacity"`
	ActiveExecutions []WorkerExecutionRef `json:"activeExecutions"`
}

// Periodic liveness signal from the per-run execution supervisor. It
// continues while a script is silent and stops if the supervisor can no
// longer make progress. It does not claim that the child process itself
// is healthy or producing output.
type WorkerExecutionHeartbeat struct {
	RunID    string `json:"runId"`
	SentAtMs int64  `json:"sentAtMs"`
}

type WorkerExecutionRef struct {
	ExecutionID string `json:"executionId"`
	Status      string `json:"status"`
}

// Legacy v1 application-level liveness probe. Current sessions use WebSocket Ping/Pong control frames.
type ControllerPing struct {
	Nonce    string `json:"nonce"`
	SentAtMs int64  `json:"sentAtMs"`
}

type WorkerPong struct {
	Nonce    string `json:"nonce"`
	SentAtMs int64  `json:"sentAtMs"`
}

type WorkerGoodbye struct {
	Reason string `json:"reason"`
}

type ControllerGoodbye struct {
	Code         string `json:"code"`
	Message      string `json:"message,omitzero"`
	Retry        bool   `json:"retry"`
	RetryAfterMs int    `json:"retryAfterMs,omitzero"`
}

// Scheduled runs obey the Worker's concurrency limit; manual runs bypass that limit.
type DispatchOrigin string

const (
	DispatchOriginScheduled DispatchOrigin = "scheduled"
	DispatchOriginManual    DispatchOrigin = "manual"
)

var DispatchOriginValues = []DispatchOrigin{DispatchOriginScheduled, DispatchOriginManual}

// One concrete run of a configured WorkerTask. runId is unique per
// execution; taskId is the stable identity of the task definition.
// The controller evaluates the task schedule and never sends a
// schedule to the worker. script is a Bash-compatible script.
type WorkerExecutionDispatch struct {
	RunID string `json:"runId"`
	// Omitted by older Controllers and interpreted as scheduled.
	Origin           DispatchOrigin `json:"origin,omitzero"`
	TaskID           string         `json:"taskId"`
	TaskName         string         `json:"taskName"`
	Script           string         `json:"script"`
	WorkingDirectory string         `json:"workingDirectory,omitzero"`
	TimeoutMs        int            `json:"timeoutMs,omitzero"`
	// Requested execution-supervisor heartbeat cadence. The controller monitors missed heartbeats using its configured execution timeout.
	HeartbeatIntervalMs int `json:"heartbeatIntervalMs,omitzero"`
}

// The worker has durably stored this run before acknowledging acceptance.
type WorkerExecutionAccepted struct {
	RunID        string `json:"runId"`
	TaskID       string `json:"taskId"`
	AcceptedAtMs int64  `json:"acceptedAtMs"`
}

type WorkerExecutionRejected struct {
	RunID   string `json:"runId"`
	TaskID  string `json:"taskId"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

type WorkerExecutionStarted struct {
	RunID       string `json:"runId"`
	TaskID      string `json:"taskId"`
	StartedAtMs int64  `json:"startedAtMs"`
}

type Stream string

const (
	StreamStdout Stream = "stdout"
	StreamStderr Stream = "stderr"
)

var StreamValues = []Stream{StreamStdout, StreamStderr}

// Output chunks are ordered per run and retained until acknowledged.
type WorkerExecutionOutput struct {
	RunID    string `json:"runId"`
	Sequence int64  `json:"sequence"`
	Stream   Stream `json:"stream"`
	Data     string `json:"data"`
}

// Cumulative acknowledgement after output through sequence is durably stored.
type WorkerExecutionOutputAck struct {
	RunID    string `json:"runId"`
	Sequence int64  `json:"sequence"`
}

// Acknowledge a terminal result after the controller has durably stored it.
type WorkerExecutionCompletedAck struct {
	RunID  string `json:"runId"`
	TaskID string `json:"taskId"`
}

type WorkerExecutionCancel struct {
	RunID  string `json:"runId"`
	Reason string `json:"reason,omitzero"`
}

type Status string

const (
	StatusSucceeded   Status = "succeeded"
	StatusFailed      Status = "failed"
	StatusCancelled   Status = "cancelled"
	StatusTimedOut    Status = "timed_out"
	StatusInterrupted Status = "interrupted"
)

var StatusValues = []Status{StatusSucceeded, StatusFailed, StatusCancelled, StatusTimedOut, StatusInterrupted}

// Terminal process result. lastOutputSequence is the final queued
// output sequence, or -1 when the run produced no output. The controller
// waits for all chunks through this sequence before finalizing logs.
type WorkerExecutionCompleted struct {
	RunID              string `json:"runId"`
	TaskID             string `json:"taskId"`
	FinishedAtMs       int64  `json:"finishedAtMs"`
	Status             Status `json:"status"`
	ExitCode           int    `json:"exitCode,omitzero"`
	LastOutputSequence int64  `json:"lastOutputSequence"`
	Error              string `json:"error,omitzero"`
}
