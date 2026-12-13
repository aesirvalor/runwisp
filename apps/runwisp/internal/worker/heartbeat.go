// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/coder/websocket"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
)

const shutdownWriteTimeout = 2 * time.Second

type sessionReadResult struct {
	messageType websocket.MessageType
	payload     []byte
	err         error
}

// InventoryFunc returns the worker's complete current execution inventory.
// It must not block; the heartbeat loop calls it once per heartbeat.
type InventoryFunc func() []workerprotocol.WorkerExecutionRef

// ControllerShutdownError reports a controller-requested session shutdown.
type ControllerShutdownError struct {
	Code         string
	Message      string
	Retry        bool
	RetryAfterMs int
}

func (e *ControllerShutdownError) Error() string {
	if e.Message == "" {
		return fmt.Sprintf("controller closed worker session (%s)", e.Code)
	}
	return fmt.Sprintf("controller closed worker session (%s): %s", e.Code, e.Message)
}

// Run maintains an established worker session until the context is canceled
// or the controller closes the session. The inventory callback should return
// a snapshot, not a delta.
func (c *Connection) Run(ctx context.Context, inventory InventoryFunc) error {
	if c == nil || c.Conn == nil {
		return fmt.Errorf("worker connection is nil")
	}
	if c.Welcome.HeartbeatIntervalMs <= 0 || c.Welcome.HeartbeatTimeoutMs <= c.Welcome.HeartbeatIntervalMs {
		return fmt.Errorf("worker connection has invalid heartbeat settings")
	}
	if c.Manager != nil {
		c.Manager.AttachSession(c)
		defer c.Manager.DetachSession(c)
	}
	if inventory == nil {
		inventory = func() []workerprotocol.WorkerExecutionRef { return []workerprotocol.WorkerExecutionRef{} }
	}

	// The reader must outlive ctx cancellation so graceful shutdown can write goodbye.
	reads := make(chan sessionReadResult, 1)
	readerStop := make(chan struct{})
	defer close(readerStop)
	go func() {
		for {
			messageType, payload, err := c.Conn.Read(context.Background())
			select {
			case reads <- sessionReadResult{messageType: messageType, payload: payload, err: err}:
			case <-readerStop:
				return
			}
			if err != nil {
				return
			}
		}
	}()

	heartbeatInterval := time.Duration(c.Welcome.HeartbeatIntervalMs) * time.Millisecond
	controllerTimeout := time.Duration(c.Welcome.HeartbeatTimeoutMs) * time.Millisecond
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()

	// The Controller must send controller:ping frames often enough to stay
	// within heartbeatTimeoutMs. Any valid inbound session frame proves that
	// the Controller is still responsive and resets this watchdog.
	controllerWatchdog := time.NewTimer(controllerTimeout)
	defer controllerWatchdog.Stop()
	resetControllerWatchdog := func() {
		if !controllerWatchdog.Stop() {
			select {
			case <-controllerWatchdog.C:
			default:
			}
		}
		controllerWatchdog.Reset(controllerTimeout)
	}

	// Send an initial inventory immediately after registration.
	if err := c.sendHeartbeat(ctx, inventory()); err != nil {
		_ = c.Close()
		return fmt.Errorf("send initial worker heartbeat: %w", err)
	}
	if c.Manager != nil {
		if err := c.Manager.ReplayPendingOutput(ctx, c); err != nil {
			_ = c.Close()
			return fmt.Errorf("replay pending worker output: %w", err)
		}
	}
	if c.Manager != nil {
		if err := c.Manager.ReplayCompleted(ctx, c); err != nil {
			_ = c.Close()
			return fmt.Errorf("replay completed worker executions: %w", err)
		}
	}

	// This second snapshot marks the end of the initial replay pass. Output
	// beyond the first page continues as cumulative ACKs arrive; the Controller
	// keeps completing runs pending until their promised final sequence arrives.
	// The first heartbeat remains early so a large replay does not look idle.
	if err := c.sendHeartbeat(ctx, inventory()); err != nil {
		_ = c.Close()
		return fmt.Errorf("send reconciled worker heartbeat: %w", err)
	}

	for {
		select {
		case <-ctx.Done():
			c.gracefulShutdown(reads)
			return ctx.Err()
		case result := <-reads:
			if result.err != nil {
				if ctx.Err() != nil {
					c.gracefulShutdown(reads)
					return ctx.Err()
				}
				_ = c.Close()
				return fmt.Errorf("read controller session message: %w", result.err)
			}
			if result.messageType != websocket.MessageText {
				_ = c.Close()
				return fmt.Errorf("expected text controller session frame")
			}
			if err := c.handleControllerMessage(ctx, result.payload); err != nil {
				_ = c.Close()
				return err
			}
			resetControllerWatchdog()
		case <-controllerWatchdog.C:
			// Do not wait for the unresponsive peer to complete a WebSocket
			// close handshake. Force-close the transport so Run returns at
			// the configured liveness deadline and the lifecycle can reconnect.
			_ = c.Conn.CloseNow()
			return fmt.Errorf("controller heartbeat timeout: no controller messages received within %s", controllerTimeout)
		case <-ticker.C:
			if err := c.sendHeartbeat(ctx, inventory()); err != nil {
				_ = c.Close()
				return fmt.Errorf("send worker heartbeat: %w", err)
			}
		}
	}
}

func (c *Connection) sendHeartbeat(ctx context.Context, active []workerprotocol.WorkerExecutionRef) error {
	if active == nil {
		active = []workerprotocol.WorkerExecutionRef{}
	}
	now := time.Now().UnixMilli()
	heartbeat := workerprotocol.WorkerHeartbeat{
		BootID:           c.BootID,
		SentAtMs:         now,
		ActiveCount:      len(active),
		Capacity:         c.Concurrency,
		ActiveExecutions: active,
	}
	return c.writeEnvelope(ctx, "worker:heartbeat", heartbeat)
}

func (c *Connection) handleControllerMessage(ctx context.Context, frame []byte) error {
	var envelope workerprotocol.WorkerEnvelope
	if err := json.Unmarshal(frame, &envelope); err != nil {
		return fmt.Errorf("decode controller session message: %w", err)
	}
	if envelope.Error != nil {
		return fmt.Errorf("controller session error (%s): %s", envelope.Error.Code, envelope.Error.Message)
	}
	switch envelope.Type {
	case "controller:ping":
		var ping workerprotocol.ControllerPing
		if len(envelope.Data) == 0 {
			return fmt.Errorf("controller ping is missing data")
		}
		if err := json.Unmarshal(envelope.Data, &ping); err != nil {
			return fmt.Errorf("decode controller ping: %w", err)
		}
		if ping.Nonce == "" {
			return fmt.Errorf("controller ping is missing nonce")
		}
		return c.writeEnvelope(ctx, "worker:pong", workerprotocol.WorkerPong{
			Nonce:    ping.Nonce,
			SentAtMs: time.Now().UnixMilli(),
		})
	case "execution:dispatch":
		return c.handleExecutionDispatch(ctx, envelope.Data)
	case "execution:cancel":
		var cancel workerprotocol.WorkerExecutionCancel
		if err := json.Unmarshal(envelope.Data, &cancel); err != nil || cancel.RunID == "" {
			return fmt.Errorf("decode execution cancellation: invalid payload")
		}
		if c.Manager == nil || !c.Manager.Cancel(cancel.RunID) {
			return nil
		}
		return nil
	case "execution:output:ack":
		var ack workerprotocol.WorkerExecutionOutputAck
		if err := json.Unmarshal(envelope.Data, &ack); err != nil || ack.RunID == "" {
			return fmt.Errorf("decode execution output acknowledgement: invalid payload")
		}
		if c.RunStore == nil {
			return fmt.Errorf("worker run store is not configured")
		}
		if err := c.RunStore.AcknowledgeOutput(ctx, ack.RunID, ack.Sequence); err != nil {
			return err
		}
		if c.Manager != nil {
			return c.Manager.ReplayPendingOutput(ctx, c)
		}
		return nil
	case "execution:completed:ack":
		var ack workerprotocol.WorkerExecutionCompletedAck
		if err := json.Unmarshal(envelope.Data, &ack); err != nil || ack.RunID == "" || ack.TaskID == "" {
			return fmt.Errorf("decode execution completion acknowledgement: invalid payload")
		}
		if c.RunStore == nil {
			return fmt.Errorf("worker run store is not configured")
		}
		return c.RunStore.AcknowledgeCompletion(ctx, ack.RunID, ack.TaskID)
	case "controller:goodbye":
		var goodbye workerprotocol.ControllerGoodbye
		if len(envelope.Data) == 0 {
			return fmt.Errorf("controller goodbye is missing data")
		}
		if err := json.Unmarshal(envelope.Data, &goodbye); err != nil {
			return fmt.Errorf("decode controller goodbye: %w", err)
		}
		return &ControllerShutdownError{
			Code:         goodbye.Code,
			Message:      goodbye.Message,
			Retry:        goodbye.Retry,
			RetryAfterMs: goodbye.RetryAfterMs,
		}
	default:
		return fmt.Errorf("unexpected controller session message %q", envelope.Type)
	}
}

func (c *Connection) gracefulShutdown(reads <-chan sessionReadResult) {
	writeCtx, cancelWrite := context.WithTimeout(context.Background(), shutdownWriteTimeout)
	_ = c.writeEnvelope(writeCtx, "worker:goodbye", workerprotocol.WorkerGoodbye{
		Reason: "worker shutting down",
	})
	cancelWrite()

	// Let the controller receive goodbye and close its side cleanly.
	waitCtx, cancelWait := context.WithTimeout(context.Background(), shutdownWriteTimeout)
	defer cancelWait()
	select {
	case <-reads:
	case <-waitCtx.Done():
	}
	_ = c.Close()
}
