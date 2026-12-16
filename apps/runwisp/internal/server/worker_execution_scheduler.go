// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package server

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/oklog/ulid/v2"
	"github.com/runwisp/runwisp/apps/runwisp/internal/events"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
)

// restoreWorkerExecutionSchedules rehydrates Controller-owned schedules after
// the shared cron scheduler has started. These callbacks never enter the local
// TaskManager.
func (srv *Server) restoreWorkerExecutionSchedules(ctx context.Context) error {
	if srv.workerDB == nil || srv.scheduler == nil {
		return nil
	}
	definitions, err := srv.workerDB.ListWorkerExecutionDefinitions(ctx)
	if err != nil {
		return err
	}
	for _, definition := range definitions {
		if !definition.Enabled {
			continue
		}
		if err := srv.scheduleWorkerExecutionDefinition(definition); err != nil {
			slog.Error("failed to restore worker execution schedule",
				"execution_id", definition.ID, "error", err)
		}
	}
	return nil
}

// scheduleWorkerExecutionDefinition replaces the cron registration for one
// definition. It is also the hook used by the management API after mutations.
func (srv *Server) scheduleWorkerExecutionDefinition(definition storage.WorkerExecutionDefinition) error {
	if !definition.Enabled {
		if srv.scheduler != nil {
			srv.scheduler.RemoveExternalSchedule(definition.ID)
		}
		return nil
	}
	if srv.scheduler == nil {
		return fmt.Errorf("scheduler is not active")
	}
	srv.scheduler.RemoveExternalSchedule(definition.ID)
	captured := definition
	return srv.scheduler.AddExternalSchedule(definition.ID, definition.Cron, func() {
		srv.dispatchScheduledWorkerExecution(captured)
	})
}

func (srv *Server) removeWorkerExecutionSchedule(executionID string) {
	if srv.scheduler != nil {
		srv.scheduler.RemoveExternalSchedule(executionID)
	}
}

func (srv *Server) dispatchScheduledWorkerExecution(definition storage.WorkerExecutionDefinition) {
	ctx, cancel := context.WithTimeout(context.Background(), workerWriteTimeout)
	defer cancel()

	now := time.Now().UTC()
	runID := ulid.Make().String()
	worker, err := srv.workerDB.GetWorker(ctx, definition.WorkerID)
	if err != nil {
		slog.Error("failed to look up assigned worker for scheduled execution",
			"execution_id", definition.ID, "worker_id", definition.WorkerID, "error", err)
		return
	}

	_, inserted, err := srv.workerDB.CreateDispatchedWorkerExecution(
		ctx, definition.WorkerID, runID, definition.ID, definition.Name, now,
	)
	if err != nil {
		slog.Error("failed to persist scheduled worker execution",
			"execution_id", definition.ID, "worker_id", definition.WorkerID, "error", err)
		return
	}
	if !inserted {
		return
	}
	if worker.Status != "online" || worker.SessionID == "" {
		srv.failScheduledWorkerExecution(definition, runID,
			"worker_unavailable: assigned worker was offline when the schedule fired", now)
		return
	}
	session := srv.workerSession(definition.WorkerID)
	if session == nil || session.sessionID != worker.SessionID || session.conn == nil {
		srv.failScheduledWorkerExecution(definition, runID,
			"worker_unavailable: assigned worker connection was unavailable when the schedule fired", now)
		return
	}

	// Scheduled occurrences are time-sensitive: never wait for a slot.
	// The session inventory is authoritative for the current worker process.
	if !session.tryAcquireExecution(runID) {
		srv.failScheduledWorkerExecution(definition, runID,
			"worker_capacity_exceeded: assigned worker had no available execution slot when the schedule fired", now)
		return
	}

	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: runID, TaskID: definition.ID, TaskName: definition.Name,
		Script: definition.Command,
	}
	if err := writeWorkerEnvelope(session.conn, "execution:dispatch", dispatch); err != nil {
		session.releaseExecution(runID)
		srv.failScheduledWorkerExecution(definition, runID,
			"dispatch_failed: controller could not deliver the execution dispatch: "+err.Error(), time.Now().UTC())
		return
	}
	srv.publishWorkerExecutionUpdate(definition.WorkerID, runID, "dispatched", "")
}

func (srv *Server) failScheduledWorkerExecution(
	definition storage.WorkerExecutionDefinition,
	runID, message string,
	at time.Time,
) {
	ctx, cancel := context.WithTimeout(context.Background(), workerWriteTimeout)
	defer cancel()
	if err := srv.workerDB.FailDispatchedWorkerExecution(
		ctx, definition.WorkerID, runID, definition.ID, message, at,
	); err != nil {
		slog.Error("failed to persist scheduled worker execution failure",
			"execution_id", definition.ID, "run_id", runID, "error", err)
		return
	}
	srv.publishWorkerExecutionUpdate(definition.WorkerID, runID, "failed", message)
}

func (srv *Server) publishWorkerExecutionUpdate(workerID, runID, status, message string) {
	if srv.eventBus == nil {
		return
	}
	srv.eventBus.Publish(events.EventWorkerExecutionUpdated, events.WorkerExecutionUpdatedEvent{
		WorkerID: workerID, RunID: runID, Status: status, Error: message,
	})
}
