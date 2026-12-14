// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

// handleExecutionDispatch validates a dispatch and delegates admission to the
// process manager when the Worker lifecycle has installed one.
func (c *Connection) handleExecutionDispatch(ctx context.Context, payload []byte) error {
	if len(payload) == 0 {
		return fmt.Errorf("execution dispatch is missing data")
	}
	var dispatch workerprotocol.WorkerExecutionDispatch
	if err := json.Unmarshal(payload, &dispatch); err != nil {
		return fmt.Errorf("decode execution dispatch: %w", err)
	}
	// The generated type uses an int with omitzero, so inspect the raw
	// optional field to distinguish an omitted timeout from an explicit zero.
	var optionalFields struct {
		TimeoutMs *int `json:"timeoutMs"`
	}
	if err := json.Unmarshal(payload, &optionalFields); err != nil {
		return fmt.Errorf("decode execution dispatch options: %w", err)
	}
	if optionalFields.TimeoutMs != nil && *optionalFields.TimeoutMs < 1 {
		return c.rejectDispatch(ctx, dispatch.RunID, dispatch.TaskID, "invalid_dispatch", "timeoutMs must be at least 1 when provided")
	}
	if dispatch.RunID == "" || dispatch.TaskID == "" {
		return fmt.Errorf("execution dispatch is missing runId or taskId")
	}
	if reason := validateDispatch(dispatch); reason != "" {
		return c.rejectDispatch(ctx, dispatch.RunID, dispatch.TaskID, "invalid_dispatch", reason)
	}
	if c.Manager != nil {
		return c.Manager.handleDispatch(ctx, c, dispatch)
	}
	if c.RunStore == nil {
		return fmt.Errorf("worker run store is not configured")
	}

	acceptedAt := time.Now().UTC()
	record, _, err := c.RunStore.AcceptRun(ctx, dispatch.RunID, dispatch.TaskID, dispatch.TaskName, c.BootID, acceptedAt)
	if err != nil {
		if err == ErrRunIDConflict {
			return c.rejectDispatch(ctx, dispatch.RunID, dispatch.TaskID, "run_id_conflict", "runId is already associated with another task")
		}
		return fmt.Errorf("persist dispatched run %q: %w", dispatch.RunID, err)
	}

	// A duplicate dispatch reports the existing durable state. It is never
	// launched here, regardless of whether it is accepted, running, or terminal.
	switch record.Status {
	case RunStatusAccepted:
		return c.writeEnvelope(ctx, "execution:accepted", workerprotocol.WorkerExecutionAccepted{
			RunID: dispatch.RunID, TaskID: dispatch.TaskID, AcceptedAtMs: record.AcceptedAt.UnixMilli(),
		})
	case RunStatusRunning:
		if record.StartedAt == nil {
			return fmt.Errorf("running worker run %q has no started timestamp", dispatch.RunID)
		}
		return c.writeEnvelope(ctx, "execution:started", workerprotocol.WorkerExecutionStarted{
			RunID: dispatch.RunID, TaskID: dispatch.TaskID, StartedAtMs: record.StartedAt.UnixMilli(),
		})
	default:
		if !isTerminalRunStatus(record.Status) || record.FinishedAt == nil {
			return fmt.Errorf("worker run %q has invalid durable status %q", dispatch.RunID, record.Status)
		}
		var exitCode int
		if record.ExitCode != nil {
			exitCode = *record.ExitCode
		}
		return c.writeEnvelope(ctx, "execution:completed", workerprotocol.WorkerExecutionCompleted{
			RunID: dispatch.RunID, TaskID: dispatch.TaskID,
			FinishedAtMs: record.FinishedAt.UnixMilli(), Status: workerprotocol.Status(record.Status),
			ExitCode: exitCode, LastOutputSequence: record.LastOutputSequence, Error: record.Error,
		})
	}
}

func validateDispatch(dispatch workerprotocol.WorkerExecutionDispatch) string {
	switch {
	case len(dispatch.RunID) > 128:
		return "runId must be between 1 and 128 characters"
	case len(dispatch.TaskID) > 128:
		return "taskId must be between 1 and 128 characters"
	case len(dispatch.TaskName) == 0 || len(dispatch.TaskName) > 256:
		return "taskName must be between 1 and 256 characters"
	case len(dispatch.Script) == 0 || len(dispatch.Script) > 1<<20:
		return "script must be between 1 byte and 1 MiB"
	case len(dispatch.WorkingDirectory) > 4096:
		return "workingDirectory must not exceed 4096 bytes"
	case dispatch.TimeoutMs < 0 || dispatch.TimeoutMs > 604800000:
		return "timeoutMs must be between 1 and 604800000 when provided"
	case dispatch.HeartbeatIntervalMs != 0 && (dispatch.HeartbeatIntervalMs < 1000 || dispatch.HeartbeatIntervalMs > 300000):
		return "heartbeatIntervalMs must be between 1000 and 300000 when provided"
	default:
		return ""
	}
}

func (c *Connection) rejectDispatch(ctx context.Context, runID, taskID, code, message string) error {
	return c.writeEnvelope(ctx, "execution:rejected", workerprotocol.WorkerExecutionRejected{
		RunID: runID, TaskID: taskID, Code: code, Message: message,
	})
}
