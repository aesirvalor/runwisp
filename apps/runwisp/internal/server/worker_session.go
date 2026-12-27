// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
	"github.com/oklog/ulid/v2"
	"github.com/runwisp/runwisp/apps/runwisp/internal/events"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
	"github.com/runwisp/runwisp/apps/runwisp/internal/server/auth"
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
)

const (
	workerSubprotocol                   = "runwisp.worker.v1"
	workerHandshakeTimeout              = 20 * time.Second
	workerHeartbeatInterval             = 15 * time.Second
	workerHeartbeatTimeout              = 45 * time.Second
	workerMaxFrameBytes                 = 1 << 20
	workerMaxHandshakeBytes             = 64 << 10
	workerWriteTimeout                  = 10 * time.Second
	workerExecutionHeartbeatTimeout     = 6 * time.Hour
	workerExecutionTimeoutCheckInterval = time.Minute
)

type workerSessionConn struct {
	sessionID    string
	credentialID string
	conn         *websocket.Conn

	heartbeatMu     sync.RWMutex
	lastHeartbeatAt time.Time

	capacityMu sync.Mutex
	activeCount int
	capacity int
	activeRuns map[string]struct{}
}

func (session *workerSessionConn) markHeartbeat(now time.Time) {
	session.heartbeatMu.Lock()
	session.lastHeartbeatAt = now.UTC()
	session.heartbeatMu.Unlock()
}

func (session *workerSessionConn) heartbeatAt() time.Time {
	session.heartbeatMu.RLock()
	defer session.heartbeatMu.RUnlock()
	return session.lastHeartbeatAt
}

func (session *workerSessionConn) setExecutionInventory(active []workerprotocol.WorkerExecutionRef, capacity int) {
	session.capacityMu.Lock()
	defer session.capacityMu.Unlock()
	session.capacity = capacity
	session.activeCount = len(active)
	session.activeRuns = make(map[string]struct{}, len(active))
	for _, run := range active {
		session.activeRuns[run.ExecutionID] = struct{}{}
	}
}

// trackExecution updates the Controller's view of this Worker's active runs.
// It deliberately does not enforce capacity; only the Worker admits work.
func (session *workerSessionConn) trackExecution(runID string) {
	session.capacityMu.Lock()
	defer session.capacityMu.Unlock()
	if session.activeRuns == nil {
		session.activeRuns = make(map[string]struct{})
	}
	if _, exists := session.activeRuns[runID]; exists {
		return
	}
	session.activeRuns[runID] = struct{}{}
	session.activeCount++
}

func (session *workerSessionConn) releaseExecution(runID string) {
	session.capacityMu.Lock()
	defer session.capacityMu.Unlock()
	if _, exists := session.activeRuns[runID]; !exists {
		return
	}
	delete(session.activeRuns, runID)
	if session.activeCount > 0 {
		session.activeCount--
	}
}

type workerReadResult struct {
	messageType websocket.MessageType
	payload     []byte
	err         error
}

func (srv *Server) setWorkerSession(workerID, sessionID, credentialID string, conn *websocket.Conn, capacity int) {
	srv.workerSessionsMu.Lock()
	if srv.workerSessions == nil {
		srv.workerSessions = make(map[string]*workerSessionConn)
	}
	srv.workerSessions[workerID] = &workerSessionConn{
		sessionID: sessionID, credentialID: credentialID, conn: conn,
		capacity: capacity, activeRuns: make(map[string]struct{}), lastHeartbeatAt: time.Now().UTC(),
	}
	srv.workerSessionsMu.Unlock()
}

func (srv *Server) workerSession(workerID string) *workerSessionConn {
	srv.workerSessionsMu.RLock()
	defer srv.workerSessionsMu.RUnlock()
	return srv.workerSessions[workerID]
}

func (srv *Server) removeWorkerSession(workerID, sessionID string) {
	srv.workerSessionsMu.Lock()
	defer srv.workerSessionsMu.Unlock()
	if current := srv.workerSessions[workerID]; current != nil && current.sessionID == sessionID {
		delete(srv.workerSessions, workerID)
	}
}

func offeredWorkerSubprotocol(r *http.Request) bool {
	for _, protocol := range strings.Split(r.Header.Get("Sec-WebSocket-Protocol"), ",") {
		if strings.TrimSpace(protocol) == workerSubprotocol {
			return true
		}
	}
	return false
}

func (srv *Server) handleWorkerWebSocket(w http.ResponseWriter, r *http.Request) {
	if srv.workerDB == nil {
		http.NotFound(w, r)
		return
	}
	if !offeredWorkerSubprotocol(r) {
		http.Error(w, "worker WebSocket subprotocol required", http.StatusBadRequest)
		return
	}
	if srv.workerCredentialFailures.refuse(w, r) {
		return
	}
	// The claimed ID is untrusted telemetry until the bearer credential is
	// authenticated. It lets the UI report attempts to use unknown profiles
	// even though those requests are rejected before the WebSocket handshake.
	claimedWorkerID := r.Header.Get("X-RunWisp-Worker-ID")
	if claimedWorkerID != "" && validWorkerProfileID(claimedWorkerID) {
		if _, lookupErr := srv.workerDB.GetWorker(r.Context(), claimedWorkerID); errors.Is(lookupErr, storage.ErrWorkerNotFound) {
			if srv.eventBus != nil {
				srv.eventBus.Publish(events.EventWorkerConnectionRejected, events.WorkerConnectionRejectedEvent{
					WorkerID: claimedWorkerID, Reason: "unregistered_worker",
				})
			}
			srv.workerCredentialFailures.fail(w, r)
			http.Error(w, "unregistered worker profile", http.StatusForbidden)
			return
		}
	}
	token := auth.BearerToken(r.Header.Get("Authorization"))
	if token == "" {
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		srv.workerCredentialFailures.fail(w, r)
		return
	}
	credential, err := srv.workerDB.AuthenticateWorkerCredential(r.Context(), token)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerCredentialInvalid) {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			srv.workerCredentialFailures.fail(w, r)
			return
		}
		http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
		return
	}

	conn, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:    []string{workerSubprotocol},
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		return
	}
	if conn.Subprotocol() != workerSubprotocol {
		_ = conn.Close(websocket.StatusPolicyViolation, "worker subprotocol negotiation failed")
		return
	}
	defer conn.CloseNow()
	conn.SetReadLimit(workerMaxHandshakeBytes)

	handshakeCtx, cancel := context.WithTimeout(r.Context(), workerHandshakeTimeout)
	defer cancel()
	messageType, payload, err := conn.Read(handshakeCtx)
	if err != nil {
		_ = conn.Close(websocket.StatusPolicyViolation, "worker hello required")
		return
	}
	if messageType != websocket.MessageText {
		_ = conn.Close(websocket.StatusUnsupportedData, "worker protocol requires text frames")
		return
	}
	var envelope workerprotocol.WorkerEnvelope
	if err := json.Unmarshal(payload, &envelope); err != nil || envelope.Type != "worker:hello" || !workerPayloadObject(envelope.Data) {
		_ = conn.Close(websocket.StatusPolicyViolation, "invalid worker hello")
		return
	}
	var hello workerprotocol.WorkerHello
	if err := json.Unmarshal(envelope.Data, &hello); err != nil || !validWorkerHello(hello) {
		_ = conn.Close(websocket.StatusPolicyViolation, "invalid worker hello payload")
		return
	}
	if hello.WorkerID != credential.WorkerID {
		reason := "identity_mismatch"
		if _, lookupErr := srv.workerDB.GetWorker(r.Context(), hello.WorkerID); errors.Is(lookupErr, storage.ErrWorkerNotFound) {
			reason = "unregistered_worker"
		}
		if srv.eventBus != nil {
			srv.eventBus.Publish(events.EventWorkerConnectionRejected, events.WorkerConnectionRejectedEvent{
				WorkerID: hello.WorkerID, Reason: reason,
			})
		}
		_ = conn.Close(websocket.StatusPolicyViolation, "workerId does not match the authenticated credential")
		return
	}

	previousWorker, err := srv.workerDB.GetWorker(r.Context(), credential.WorkerID)
	if err != nil {
		_ = conn.Close(websocket.StatusInternalError, "worker profile lookup failed")
		return
	}
	bootChanged := previousWorker.BootID != "" && previousWorker.BootID != hello.BootID

	sessionID := ulid.Make().String()
	now := time.Now().UTC()
	if err := srv.workerDB.RegisterWorkerSession(
		r.Context(), credential.WorkerID, credential.ID, sessionID, hello.BootID,
		hello.Version, hello.Os, hello.Arch, hello.Host,
		hello.Concurrency, hello.Capabilities, now,
	); err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) || errors.Is(err, storage.ErrWorkerCredentialInvalid) {
			_ = conn.Close(websocket.StatusPolicyViolation, "worker identity or credential is no longer valid")
			return
		}
		if errors.Is(err, storage.ErrWorkerSessionActive) {
			if srv.eventBus != nil {
				srv.eventBus.Publish(events.EventWorkerConnectionRejected, events.WorkerConnectionRejectedEvent{
					WorkerID: hello.WorkerID, Reason: "already_connected",
				})
			}
			_ = writeWorkerEnvelope(conn, "controller:goodbye", workerprotocol.ControllerGoodbye{
				Code:    "worker_already_connected",
				Message: "this worker identity already has an active session; disconnect it before connecting another instance",
				Retry:   false,
			})
			_ = conn.Close(websocket.StatusPolicyViolation, "worker identity already connected")
			return
		}
		_ = conn.Close(websocket.StatusInternalError, "worker registration failed")
		return
	}

	welcome := workerprotocol.ControllerWelcome{
		WorkerID: credential.WorkerID, SessionID: sessionID,
		HeartbeatIntervalMs: int(workerHeartbeatInterval / time.Millisecond),
		HeartbeatTimeoutMs:  int(workerHeartbeatTimeout / time.Millisecond),
		MaxFrameBytes:       workerMaxFrameBytes,
		ServerTimeMs:        time.Now().UnixMilli(),
	}
	if err := writeWorkerEnvelope(conn, "controller:welcome", welcome); err != nil {
		_ = srv.workerDB.DisconnectWorker(context.Background(), credential.WorkerID, sessionID, "welcome_write_failed", time.Now().UTC())
		return
	}
	srv.setWorkerSession(credential.WorkerID, sessionID, credential.ID, conn, hello.Concurrency)
	srv.publishWorkerUpdated(credential.WorkerID, "online")
	remoteIP := workerRemoteIP(r.RemoteAddr)
	slog.Info(fmt.Sprintf("worker from %s : %s : %s has connected", remoteIP, credential.WorkerID, credential.ID))
	srv.runWorkerSession(r.Context(), conn, credential.WorkerID, credential.ID, sessionID, hello.BootID, bootChanged, remoteIP)
}

func workerRemoteIP(remoteAddr string) string {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err == nil {
		return host
	}
	if remoteAddr == "" {
		return "unknown"
	}
	return remoteAddr
}

func validWorkerProfileID(id string) bool {
	if len(id) < 1 || len(id) > 128 {
		return false
	}
	for i, r := range id {
		valid := r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' ||
			(i > 0 && (r == '-' || r == '_' || r == '.'))
		if !valid {
			return false
		}
	}
	return true
}

func validWorkerHello(hello workerprotocol.WorkerHello) bool {
	if !validWorkerProfileID(hello.WorkerID) || hello.BootID == "" || len(hello.BootID) > 128 || hello.Capabilities == nil ||
		hello.Version == "" || len(hello.Version) > 64 ||
		hello.Os == "" || len(hello.Os) > 32 ||
		hello.Arch == "" || len(hello.Arch) > 32 ||
		len(hello.Host) > 255 || hello.Concurrency < 1 || hello.Concurrency > 1024 ||
		len(hello.Capabilities) > 128 {
		return false
	}
	for _, capability := range hello.Capabilities {
		if capability == "" || len(capability) > 128 {
			return false
		}
	}
	return true
}

func writeWorkerEnvelope(conn *websocket.Conn, messageType string, data any) error {
	payload, err := json.Marshal(data)
	if err != nil {
		return err
	}
	frame, err := json.Marshal(workerprotocol.WorkerEnvelope{Type: messageType, Data: payload})
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), workerWriteTimeout)
	defer cancel()
	return conn.Write(ctx, websocket.MessageText, frame)
}

func (srv *Server) runWorkerSession(parent context.Context, conn *websocket.Conn, workerID, credentialID, sessionID, bootID string, bootChanged bool, remoteIP string) {
	reason := "disconnected"
	connectionStatus := "lost"
	defer func() {
		// Remove this exact session before publishing Offline so an immediate
		// API read cannot observe the just-closed socket as still connected.
		srv.removeWorkerSession(workerID, sessionID)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.workerDB.DisconnectWorker(ctx, workerID, sessionID, reason, time.Now().UTC()); err == nil {
			srv.publishWorkerUpdated(workerID, "offline")
		}
		slog.Info(fmt.Sprintf("worker from %s : %s : %s has %s", remoteIP, workerID, credentialID, connectionStatus))
	}()

	conn.SetReadLimit(workerMaxFrameBytes)
	reads := make(chan workerReadResult, 1)
	readerStop := make(chan struct{})
	go func() {
		for {
			messageType, payload, err := conn.Read(context.Background())
			select {
			case reads <- workerReadResult{messageType: messageType, payload: payload, err: err}:
			case <-readerStop:
				return
			}
			if err != nil {
				return
			}
		}
	}()
	defer close(readerStop)

	ticker := time.NewTicker(workerHeartbeatInterval)
	defer ticker.Stop()
	reconciled := false
	executionTimeoutTicker := time.NewTicker(workerExecutionTimeoutCheckInterval)
	defer executionTimeoutTicker.Stop()

	for {
		select {
		case <-parent.Done():
			reason = "request_cancelled"
			connectionStatus = "disconnected"
			_ = writeWorkerEnvelope(conn, "controller:goodbye", workerprotocol.ControllerGoodbye{
				Code: "shutdown", Message: "controller is shutting down", Retry: true,
			})
			return
		case <-srv.shutdownCtx.Done():
			reason = "controller_shutdown"
			connectionStatus = "disconnected"
			_ = writeWorkerEnvelope(conn, "controller:goodbye", workerprotocol.ControllerGoodbye{
				Code: "shutdown", Message: "controller is shutting down", Retry: true,
			})
			return
		case <-ticker.C:
			pingCtx, cancelPing := context.WithTimeout(parent, workerWriteTimeout)
			err := conn.Ping(pingCtx)
			cancelPing()
			if err != nil {
				reason = "transport_ping_failed"
				return
			}
			// coder/websocket Ping returns only after the peer's Pong arrives.
			// A successful round trip is the transport-level liveness signal,
			// independent of whether the Worker has any active executions.
			now := time.Now().UTC()
			if session := srv.workerSession(workerID); session != nil && session.sessionID == sessionID {
				session.markHeartbeat(now)
			}
			if err := srv.workerDB.UpdateWorkerConnectionHeartbeat(parent, workerID, credentialID, sessionID, now); err != nil &&
				!errors.Is(err, storage.ErrWorkerSessionStale) {
				slog.Error("failed to persist worker connection heartbeat", "worker_id", workerID, "error", err)
			}
		case <-executionTimeoutTicker.C:
			// The six-hour execution timeout is only meaningful while this
			// exact Worker session is still responsive.
			pingCtx, cancelPing := context.WithTimeout(parent, workerWriteTimeout)
			pingErr := conn.Ping(pingCtx)
			cancelPing()
			if pingErr != nil {
				reason = "transport_ping_failed"
				return
			}
			now := time.Now().UTC()
			failed, err := srv.workerDB.FailStaleWorkerExecutions(
				parent, workerID, sessionID, now.Add(-workerExecutionHeartbeatTimeout), now,
			)
			if err != nil {
				slog.Error("failed to apply worker execution heartbeat timeout", "worker_id", workerID, "error", err)
				continue
			}
			if srv.eventBus != nil {
				for _, execution := range failed {
					srv.eventBus.Publish(events.EventWorkerExecutionUpdated, events.WorkerExecutionUpdatedEvent{
						WorkerID: workerID, RunID: execution.RunID, Status: "failed", Error: "execution supervisor heartbeat timed out after 6 hours",
					})
				}
			}
		case result := <-reads:
			if result.err != nil {
				reason = "connection_closed"
				return
			}
			if result.messageType != websocket.MessageText {
				reason = "invalid_frame_type"
				return
			}
			var envelope workerprotocol.WorkerEnvelope
			if err := json.Unmarshal(result.payload, &envelope); err != nil || envelope.Type == "" || len(envelope.Type) > 64 {
				reason = "invalid_envelope"
				return
			}
			switch envelope.Type {
			case "execution:accepted":
				var accepted workerprotocol.WorkerExecutionAccepted
				if !workerPayloadObject(envelope.Data) || json.Unmarshal(envelope.Data, &accepted) != nil ||
					!validWorkerExecutionIdentity(accepted.RunID, accepted.TaskID) || accepted.AcceptedAtMs <= 0 {
					reason = "invalid_execution_accepted"
					return
				}
				if err := srv.workerDB.AcceptWorkerExecution(parent, workerID, accepted.RunID, accepted.TaskID, time.UnixMilli(accepted.AcceptedAtMs).UTC()); err != nil {
					reason = "execution_acceptance_persistence_failed"
					return
				}
				srv.publishWorkerExecutionUpdate(workerID, accepted.RunID, "accepted", "")
			case "execution:rejected":
				var rejected workerprotocol.WorkerExecutionRejected
				if !workerPayloadObject(envelope.Data) || json.Unmarshal(envelope.Data, &rejected) != nil ||
					!validWorkerExecutionIdentity(rejected.RunID, rejected.TaskID) || rejected.Code == "" || len(rejected.Code) > 64 || len(rejected.Message) > 4096 {
					reason = "invalid_execution_rejected"
					return
				}
				if err := srv.workerDB.RejectWorkerExecution(parent, workerID, rejected.RunID, rejected.TaskID, rejected.Code, rejected.Message, time.Now().UTC()); err != nil {
					reason = "execution_rejection_persistence_failed"
					return
				}
				srv.publishWorkerExecutionUpdate(workerID, rejected.RunID, "rejected", rejected.Message)
				if session := srv.workerSession(workerID); session != nil && session.sessionID == sessionID {
					session.releaseExecution(rejected.RunID)
				}
			case "execution:started":
				var started workerprotocol.WorkerExecutionStarted
				if !workerPayloadObject(envelope.Data) || json.Unmarshal(envelope.Data, &started) != nil ||
					!validWorkerExecutionIdentity(started.RunID, started.TaskID) || started.StartedAtMs <= 0 {
					reason = "invalid_execution_started"
					return
				}
				if err := srv.workerDB.StartWorkerExecution(parent, workerID, started.RunID, started.TaskID, time.UnixMilli(started.StartedAtMs).UTC()); err != nil {
					reason = "execution_start_persistence_failed"
					return
				}
				srv.publishWorkerExecutionUpdate(workerID, started.RunID, "running", "")
			case "execution:heartbeat":
				var heartbeat workerprotocol.WorkerExecutionHeartbeat
				if !workerPayloadObject(envelope.Data) || json.Unmarshal(envelope.Data, &heartbeat) != nil ||
					!validWorkerRunID(heartbeat.RunID) || heartbeat.SentAtMs <= 0 {
					reason = "invalid_execution_heartbeat"
					return
				}
				if err := srv.workerDB.UpdateWorkerExecutionHeartbeat(
					parent, workerID, heartbeat.RunID, time.UnixMilli(heartbeat.SentAtMs).UTC(),
				); err != nil {
					reason = "execution_heartbeat_persistence_failed"
					return
				}
				if srv.eventBus != nil {
					srv.eventBus.Publish(events.EventWorkerExecutionHeartbeat, events.WorkerExecutionHeartbeatEvent{
						WorkerID: workerID, RunID: heartbeat.RunID,
						SentAt: time.UnixMilli(heartbeat.SentAtMs).UTC(),
					})
				}
			case "execution:output":
				var output workerprotocol.WorkerExecutionOutput
				if !workerPayloadObject(envelope.Data) || json.Unmarshal(envelope.Data, &output) != nil ||
					!validWorkerRunID(output.RunID) || output.Sequence < 0 ||
					(output.Stream != workerprotocol.StreamStdout && output.Stream != workerprotocol.StreamStderr) ||
					len(output.Data) == 0 || len(output.Data) > 64<<10 {
					reason = "invalid_execution_output"
					return
				}
				record, err := srv.workerDB.GetWorkerExecution(parent, workerID, output.RunID)
				if err != nil {
					reason = "execution_output_lookup_failed"
					return
				}
				ackSequence, err := srv.workerDB.AppendWorkerExecutionOutput(parent, workerID, output.RunID, record.TaskID, storage.WorkerExecutionOutputChunk{
					Sequence: output.Sequence, Stream: string(output.Stream), Data: output.Data,
				}, time.Now().UTC())
				if err != nil {
					reason = "execution_output_persistence_failed"
					return
				}
				if srv.eventBus != nil {
					srv.eventBus.Publish(events.EventWorkerExecutionOutput, events.WorkerExecutionOutputEvent{
						WorkerID: workerID, RunID: output.RunID, AfterSequence: ackSequence - 1,
					})
				}
				if err := writeWorkerEnvelope(conn, "execution:output:ack", workerprotocol.WorkerExecutionOutputAck{
					RunID: output.RunID, Sequence: ackSequence,
				}); err != nil {
					reason = "execution_output_ack_failed"
					return
				}
			case "execution:completed":
				var completed workerprotocol.WorkerExecutionCompleted
				var optionalFields struct {
					ExitCode *int `json:"exitCode"`
				}
				if !workerPayloadObject(envelope.Data) || json.Unmarshal(envelope.Data, &completed) != nil || json.Unmarshal(envelope.Data, &optionalFields) != nil ||
					!validWorkerExecutionIdentity(completed.RunID, completed.TaskID) || completed.FinishedAtMs <= 0 || completed.LastOutputSequence < -1 ||
					!validWorkerExecutionStatus(string(completed.Status)) || len(completed.Error) > 16<<10 {
					reason = "invalid_execution_completed"
					return
				}
				if err := srv.workerDB.CompleteWorkerExecution(parent, workerID, completed.RunID, completed.TaskID,
					string(completed.Status), time.UnixMilli(completed.FinishedAtMs).UTC(), optionalFields.ExitCode,
					completed.Error, completed.LastOutputSequence); err != nil {
					reason = "execution_completion_persistence_failed"
					return
				}
				stored, err := srv.workerDB.GetWorkerExecution(parent, workerID, completed.RunID)
				if err == nil {
					srv.publishWorkerExecutionUpdate(workerID, completed.RunID, stored.Status, stored.Error)
				}
				if session := srv.workerSession(workerID); session != nil && session.sessionID == sessionID {
					session.releaseExecution(completed.RunID)
				}
				// The Worker may discard its durable completion only after this ACK.
				if err := writeWorkerEnvelope(conn, "execution:completed:ack", workerprotocol.WorkerExecutionCompletedAck{
					RunID: completed.RunID, TaskID: completed.TaskID,
				}); err != nil {
					reason = "execution_completion_ack_failed"
					return
				}
			case "worker:session:ready":
				var ready workerprotocol.WorkerSessionReady
				if !workerPayloadObject(envelope.Data) || json.Unmarshal(envelope.Data, &ready) != nil ||
					ready.ActiveExecutions == nil || !validWorkerSessionReady(ready, bootID) || reconciled {
					reason = "invalid_session_ready"
					return
				}
				active := make([]storage.WorkerExecutionRecord, 0, len(ready.ActiveExecutions))
				for _, execution := range ready.ActiveExecutions {
					active = append(active, storage.WorkerExecutionRecord{ExecutionID: execution.ExecutionID, Status: execution.Status})
				}
				if err := srv.workerDB.UpdateWorkerHeartbeat(
					parent, workerID, credentialID, sessionID, bootID,
					ready.ActiveCount, ready.Capacity, active, time.Now().UTC(),
				); err != nil {
					if errors.Is(err, storage.ErrWorkerCredentialInvalid) {
						reason = "credential_revoked"
						_ = writeWorkerEnvelope(conn, "controller:goodbye", workerprotocol.ControllerGoodbye{Code: "credential_revoked", Message: "worker credential has been revoked", Retry: false})
					} else {
						reason = "stale_session"
					}
					return
				}
 				if _, err := srv.workerDB.ReconcileWorkerExecutions(
					parent, workerID, active, bootChanged, time.Now().UTC(),
				); err != nil {
					reason = "execution_reconciliation_failed"
					return
				}
				if session := srv.workerSession(workerID); session != nil && session.sessionID == sessionID {
					session.setExecutionInventory(ready.ActiveExecutions, ready.Capacity)
				}
				reconciled = true
				srv.publishWorkerUpdated(workerID, "online")
			case "worker:goodbye":
				var goodbye workerprotocol.WorkerGoodbye
				if !workerPayloadObject(envelope.Data) || json.Unmarshal(envelope.Data, &goodbye) != nil {
					reason = "invalid_goodbye"
					return
				}
				reason = goodbye.Reason
				connectionStatus = "disconnected"
				if len(reason) > 1024 {
					reason = "worker_goodbye"
				}
				if reason == "" {
					reason = "worker_goodbye"
				}
				_ = conn.Close(websocket.StatusNormalClosure, "worker disconnected")
				return
			default:
				reason = fmt.Sprintf("unexpected_message:%s", envelope.Type)
				return
			}
		}
	}
}

func (srv *Server) publishWorkerUpdated(workerID, status string) {
	if srv.eventBus == nil {
		return
	}
	srv.eventBus.Publish(events.EventWorkerUpdated, events.WorkerUpdatedEvent{
		WorkerID: workerID,
		Status:   status,
	})
}

func validWorkerSessionReady(ready workerprotocol.WorkerSessionReady, bootID string) bool {
	if ready.BootID != bootID || ready.SentAtMs <= 0 ||
		ready.ActiveCount < 0 || ready.ActiveCount > 1024 ||
		ready.Capacity < 1 || ready.Capacity > 1024 ||
		len(ready.ActiveExecutions) > 1024 ||
		ready.ActiveCount != len(ready.ActiveExecutions) {
		return false
	}
	seen := make(map[string]struct{}, len(ready.ActiveExecutions))
	for _, execution := range ready.ActiveExecutions {
		if execution.ExecutionID == "" || len(execution.ExecutionID) > 128 ||
			execution.Status == "" || len(execution.Status) > 32 {
			return false
		}
		if _, exists := seen[execution.ExecutionID]; exists {
			return false
		}
		seen[execution.ExecutionID] = struct{}{}
	}
	return true
}

func validWorkerHeartbeat(heartbeat workerprotocol.WorkerHeartbeat, bootID string) bool {
	if heartbeat.BootID != bootID || heartbeat.SentAtMs <= 0 ||
		heartbeat.ActiveCount < 0 || heartbeat.ActiveCount > 1024 ||
		heartbeat.Capacity < 1 || heartbeat.Capacity > 1024 ||
		len(heartbeat.ActiveExecutions) > 1024 ||
		heartbeat.ActiveCount != len(heartbeat.ActiveExecutions) {
		return false
	}
	seen := make(map[string]struct{}, len(heartbeat.ActiveExecutions))
	for _, execution := range heartbeat.ActiveExecutions {
		if execution.ExecutionID == "" || len(execution.ExecutionID) > 128 ||
			execution.Status == "" || len(execution.Status) > 32 {
			return false
		}
		if _, exists := seen[execution.ExecutionID]; exists {
			return false
		}
		seen[execution.ExecutionID] = struct{}{}
	}
	return true
}

func validWorkerRunID(runID string) bool {
	return runID != "" && len(runID) <= 128
}

func validWorkerExecutionIdentity(runID, taskID string) bool {
	return validWorkerRunID(runID) && taskID != "" && len(taskID) <= 128
}

func validWorkerExecutionStatus(status string) bool {
	switch status {
	case "succeeded", "failed", "cancelled", "timed_out", "interrupted":
		return true
	default:
		return false
	}
}

// workerPayloadObject rejects absent, null, and non-object payloads before decoding.
func workerPayloadObject(data json.RawMessage) bool {
	return len(data) > 0 && strings.HasPrefix(strings.TrimSpace(string(data)), "{")
}
