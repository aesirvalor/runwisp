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

// First frame after the authenticated WebSocket upgrade. bootId is
// generated once per worker process start, not persisted across restarts.
// The credential determines workerId; the worker cannot claim another
// identity in this payload.
type WorkerHello struct {
	BootID       string   `json:"bootId"`
	Version      string   `json:"version"`
	Os           string   `json:"os"`
	Arch         string   `json:"arch"`
	Host         string   `json:"host,omitzero"`
	Concurrency  int      `json:"concurrency"`
	Capabilities []string `json:"capabilities"`
}

type ControllerWelcome struct {
	WorkerID            string `json:"workerId"`
	SessionID           string `json:"sessionId"`
	HeartbeatIntervalMs int    `json:"heartbeatIntervalMs"`
	HeartbeatTimeoutMs  int    `json:"heartbeatTimeoutMs"`
	MaxFrameBytes       int    `json:"maxFrameBytes"`
	ServerTimeMs        int64  `json:"serverTimeMs"`
}

// Full current inventory, not a delta. The controller reconciles by executionId and bootId.
type WorkerHeartbeat struct {
	BootID           string               `json:"bootId"`
	SentAtMs         int64                `json:"sentAtMs"`
	ActiveCount      int                  `json:"activeCount"`
	Capacity         int                  `json:"capacity"`
	ActiveExecutions []WorkerExecutionRef `json:"activeExecutions"`
}

type WorkerExecutionRef struct {
	ExecutionID string `json:"executionId"`
	Status      string `json:"status"`
}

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
