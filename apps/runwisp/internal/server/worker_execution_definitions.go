// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package server

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/oklog/ulid/v2"
	"github.com/runwisp/runwisp/apps/runwisp/internal/cronspec"
	"github.com/runwisp/runwisp/apps/runwisp/internal/generated/workerprotocol"
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
)

type WorkerExecutionDefinitionCreateInput struct {
	WorkerIDInput
	Body struct {
		Name    string `json:"name" minLength:"1" maxLength:"255"`
		Cron    string `json:"cron" minLength:"1" maxLength:"255"`
		Command string `json:"command" minLength:"1" maxLength:"65536"`
		Enabled bool   `json:"enabled"`
	}
}

type WorkerExecutionDefinitionIDInput struct {
	WorkerIDInput
	ExecutionID string `path:"executionId" minLength:"26" maxLength:"26" pattern:"^[0-9A-HJKMNP-TV-Z]{26}$"`
}

type WorkerExecutionDefinitionUpdateInput struct {
	WorkerExecutionDefinitionIDInput
	Body struct {
		Name    string `json:"name" minLength:"1" maxLength:"255"`
		Cron    string `json:"cron" minLength:"1" maxLength:"255"`
		Command string `json:"command" minLength:"1" maxLength:"65536"`
		Enabled bool   `json:"enabled"`
	}
}

type WorkerExecutionDefinitionResponse struct {
	ID        string    `json:"id"`
	WorkerID  string    `json:"workerId"`
	Name      string    `json:"name"`
	Cron      string    `json:"cron"`
	Command   string    `json:"command"`
	Enabled   bool       `json:"enabled"`
	NextRunAt *time.Time `json:"nextRunAt,omitempty"`
	CreatedAt time.Time `json:"createdAt"`
	UpdatedAt time.Time `json:"updatedAt"`
}

type WorkerExecutionDefinitionsOutput struct {
	Body struct {
		Items []WorkerExecutionDefinitionResponse `json:"items"`
	}
}

type WorkerExecutionDefinitionOutput struct {
	Body WorkerExecutionDefinitionResponse
}

func (srv *Server) workerExecutionDefinitionResponse(definition storage.WorkerExecutionDefinition) WorkerExecutionDefinitionResponse {
	response := WorkerExecutionDefinitionResponse{
		ID: definition.ID, WorkerID: definition.WorkerID, Name: definition.Name,
		Cron: definition.Cron, Command: definition.Command, Enabled: definition.Enabled,
		CreatedAt: definition.CreatedAt, UpdatedAt: definition.UpdatedAt,
	}
	if definition.Enabled && srv.scheduler != nil {
		response.NextRunAt = srv.scheduler.GetExternalNextRun(definition.ID)
	}
	return response
}

func validateWorkerExecutionDefinition(name, cronSpec, command string) (string, string, string, error) {
	name = strings.TrimSpace(name)
	cronSpec = strings.TrimSpace(cronSpec)
	command = strings.TrimSpace(command)
	if name == "" || cronSpec == "" || command == "" {
		return "", "", "", errors.New("name, cron, and command are required")
	}
	if _, err := cronspec.NewParser().Parse(cronSpec); err != nil {
		return "", "", "", err
	}
	return name, cronSpec, command, nil
}

func (srv *Server) requireWorkerExecutionScheduler(enabled bool) error {
	if enabled && srv.scheduler == nil {
		return huma.Error409Conflict("execution scheduling is not active in this RunWisp mode")
	}
	return nil
}

func (srv *Server) humaCreateWorkerExecutionDefinition(ctx context.Context, input *WorkerExecutionDefinitionCreateInput) (*WorkerExecutionDefinitionOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	name, cronSpec, command, err := validateWorkerExecutionDefinition(input.Body.Name, input.Body.Cron, input.Body.Command)
	if err != nil {
		return nil, huma.Error400BadRequest("Invalid worker execution definition: " + err.Error())
	}
	if err := srv.requireWorkerExecutionScheduler(input.Body.Enabled); err != nil {
		return nil, err
	}
	definition := storage.WorkerExecutionDefinition{
		ID: ulid.Make().String(), WorkerID: input.WorkerID, Name: name,
		Cron: cronSpec, Command: command, Enabled: input.Body.Enabled,
	}
	if err := srv.workerDB.CreateWorkerExecutionDefinition(ctx, definition, time.Now().UTC()); err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) {
			return nil, huma.Error404NotFound("Worker not found")
		}
		return nil, huma.Error500InternalServerError("Failed to create worker execution definition", err)
	}
	stored, err := srv.workerDB.GetWorkerExecutionDefinition(ctx, definition.ID)
	if err != nil {
		return nil, huma.Error500InternalServerError("Failed to read created worker execution definition", err)
	}
	if err := srv.scheduleWorkerExecutionDefinition(*stored); err != nil {
		if deleteErr := srv.workerDB.DeleteWorkerExecutionDefinition(context.Background(), definition.ID); deleteErr != nil {
			slog.Error("failed to roll back worker execution definition after schedule registration failed",
				"execution_id", definition.ID, "error", deleteErr)
		}
		return nil, huma.Error500InternalServerError("Failed to register worker execution schedule", err)
	}
	return &WorkerExecutionDefinitionOutput{Body: srv.workerExecutionDefinitionResponse(*stored)}, nil
}

func (srv *Server) humaListWorkerExecutionDefinitions(ctx context.Context, input *WorkerIDInput) (*WorkerExecutionDefinitionsOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	if _, err := srv.workerDB.GetWorker(ctx, input.WorkerID); err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) {
			return nil, huma.Error404NotFound("Worker not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker", err)
	}
	definitions, err := srv.workerDB.ListWorkerExecutionDefinitions(ctx)
	if err != nil {
		return nil, huma.Error500InternalServerError("Failed to list worker execution definitions", err)
	}
	out := &WorkerExecutionDefinitionsOutput{}
	out.Body.Items = make([]WorkerExecutionDefinitionResponse, 0)
	for _, definition := range definitions {
		if definition.WorkerID == input.WorkerID {
			out.Body.Items = append(out.Body.Items, srv.workerExecutionDefinitionResponse(definition))
		}
	}
	return out, nil
}

func (srv *Server) humaGetWorkerExecutionDefinition(ctx context.Context, input *WorkerExecutionDefinitionIDInput) (*WorkerExecutionDefinitionOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	definition, err := srv.workerDB.GetWorkerExecutionDefinition(ctx, input.ExecutionID)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerExecutionDefinitionNotFound) {
			return nil, huma.Error404NotFound("Worker execution definition not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker execution definition", err)
	}
	if definition.WorkerID != input.WorkerID {
		return nil, huma.Error404NotFound("Worker execution definition not found")
	}
	return &WorkerExecutionDefinitionOutput{Body: srv.workerExecutionDefinitionResponse(*definition)}, nil
}

func (srv *Server) humaUpdateWorkerExecutionDefinition(ctx context.Context, input *WorkerExecutionDefinitionUpdateInput) (*WorkerExecutionDefinitionOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	name, cronSpec, command, err := validateWorkerExecutionDefinition(input.Body.Name, input.Body.Cron, input.Body.Command)
	if err != nil {
		return nil, huma.Error400BadRequest("Invalid worker execution definition: " + err.Error())
	}
	if err := srv.requireWorkerExecutionScheduler(input.Body.Enabled); err != nil {
		return nil, err
	}
	current, err := srv.workerDB.GetWorkerExecutionDefinition(ctx, input.ExecutionID)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerExecutionDefinitionNotFound) {
			return nil, huma.Error404NotFound("Worker execution definition not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker execution definition", err)
	}
	if current.WorkerID != input.WorkerID {
		return nil, huma.Error404NotFound("Worker execution definition not found")
	}
	updated := *current
	updated.Name, updated.Cron, updated.Command, updated.Enabled = name, cronSpec, command, input.Body.Enabled
	if err := srv.workerDB.UpdateWorkerExecutionDefinition(ctx, updated, time.Now().UTC()); err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) {
			return nil, huma.Error404NotFound("Worker not found")
		}
		if errors.Is(err, storage.ErrWorkerExecutionDefinitionNotFound) {
			return nil, huma.Error404NotFound("Worker execution definition not found")
		}
		return nil, huma.Error500InternalServerError("Failed to update worker execution definition", err)
	}
	stored, err := srv.workerDB.GetWorkerExecutionDefinition(ctx, updated.ID)
	if err != nil {
		return nil, huma.Error500InternalServerError("Failed to read updated worker execution definition", err)
	}
	if err := srv.scheduleWorkerExecutionDefinition(*stored); err != nil {
		// Restore the prior durable definition and schedule if registration
		// unexpectedly fails after validation.
		if rollbackErr := srv.workerDB.UpdateWorkerExecutionDefinition(ctx, *current, time.Now().UTC()); rollbackErr != nil {
			slog.Error("failed to roll back worker execution definition after schedule registration failed",
				"execution_id", updated.ID, "error", rollbackErr)
		}
		if current.Enabled {
			if rollbackErr := srv.scheduleWorkerExecutionDefinition(*current); rollbackErr != nil {
				slog.Error("failed to restore previous worker execution schedule",
					"execution_id", updated.ID, "error", rollbackErr)
			}
		}
		return nil, huma.Error500InternalServerError("Failed to register worker execution schedule", err)
	}
	return &WorkerExecutionDefinitionOutput{Body: srv.workerExecutionDefinitionResponse(*stored)}, nil
}

func (srv *Server) humaDeleteWorkerExecutionDefinition(ctx context.Context, input *WorkerExecutionDefinitionIDInput) (*struct{}, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	definition, err := srv.workerDB.GetWorkerExecutionDefinition(ctx, input.ExecutionID)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerExecutionDefinitionNotFound) {
			return nil, huma.Error404NotFound("Worker execution definition not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker execution definition", err)
	}
	if definition.WorkerID != input.WorkerID {
		return nil, huma.Error404NotFound("Worker execution definition not found")
	}
	if err := srv.workerDB.DeleteWorkerExecutionDefinition(ctx, input.ExecutionID); err != nil {
		if errors.Is(err, storage.ErrWorkerExecutionDefinitionNotFound) {
			return nil, huma.Error404NotFound("Worker execution definition not found")
		}
		return nil, huma.Error500InternalServerError("Failed to delete worker execution definition", err)
	}
	srv.removeWorkerExecutionSchedule(input.ExecutionID)
	return nil, nil
}

func (srv *Server) registerWorkerExecutionDefinitionRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "createWorkerExecutionDefinition", Method: http.MethodPost,
		Path: "/api/workers/{workerId}/executions", Summary: "Create a scheduled execution assigned to this worker",
		Tags: []string{"Workers"}, DefaultStatus: http.StatusCreated,
	}, srv.humaCreateWorkerExecutionDefinition)
	huma.Register(api, huma.Operation{
		OperationID: "listWorkerExecutionDefinitions", Method: http.MethodGet,
		Path: "/api/workers/{workerId}/executions", Summary: "List executions assigned to this worker",
		Tags: []string{"Workers"},
	}, srv.humaListWorkerExecutionDefinitions)
	huma.Register(api, huma.Operation{
		OperationID: "getWorkerExecutionDefinition", Method: http.MethodGet,
		Path: "/api/workers/{workerId}/executions/{executionId}", Summary: "Get a scheduled execution definition",
		Tags: []string{"Workers"},
	}, srv.humaGetWorkerExecutionDefinition)
	huma.Register(api, huma.Operation{
		OperationID: "updateWorkerExecutionDefinition", Method: http.MethodPut,
		Path: "/api/workers/{workerId}/executions/{executionId}", Summary: "Update a scheduled execution definition",
		Tags: []string{"Workers"},
	}, srv.humaUpdateWorkerExecutionDefinition)
	huma.Register(api, huma.Operation{
		OperationID: "runWorkerExecutionNow", Method: http.MethodPost,
		Path:    "/api/workers/{workerId}/executions/{executionId}/run",
		Summary: "Dispatch a manual run to the assigned online worker",
		Tags:    []string{"Workers"}, DefaultStatus: http.StatusAccepted,
	}, srv.humaRunWorkerExecutionNow)
	huma.Register(api, huma.Operation{
		OperationID: "deleteWorkerExecutionDefinition", Method: http.MethodDelete,
		Path: "/api/workers/{workerId}/executions/{executionId}", Summary: "Delete a scheduled execution definition",
		Tags: []string{"Workers"}, DefaultStatus: http.StatusNoContent,
	}, srv.humaDeleteWorkerExecutionDefinition)
}

type WorkerExecutionRunNowOutput struct {
	Body struct {
		RunID        string    `json:"runId"`
		WorkerID     string    `json:"workerId"`
		ExecutionID  string    `json:"executionId"`
		Status       string    `json:"status"`
		DispatchedAt time.Time `json:"dispatchedAt"`
	}
}

// humaRunWorkerExecutionNow dispatches a new, one-off run. It deliberately
// requires the assigned Worker to be online in the exact session registered
// by the Controller; it never queues or reassigns a manual run.
func (srv *Server) humaRunWorkerExecutionNow(ctx context.Context, input *WorkerExecutionDefinitionIDInput) (*WorkerExecutionRunNowOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	definition, err := srv.workerDB.GetWorkerExecutionDefinition(ctx, input.ExecutionID)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerExecutionDefinitionNotFound) {
			return nil, huma.Error404NotFound("Worker execution definition not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker execution definition", err)
	}
	if definition.WorkerID != input.WorkerID {
		return nil, huma.Error404NotFound("Worker execution definition not found")
	}

	now := time.Now().UTC()
	worker, err := srv.workerDB.GetWorker(ctx, definition.WorkerID)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) {
			return nil, huma.Error404NotFound("Assigned worker not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch assigned worker", err)
	}
	session := srv.workerSession(definition.WorkerID)
	if worker.Status != "online" || worker.SessionID == "" ||
		session == nil || session.sessionID != worker.SessionID || session.conn == nil {
		return nil, huma.Error409Conflict("assigned worker is offline; Run Now is unavailable")
	}

	runID := ulid.Make().String()
	if _, inserted, err := srv.workerDB.CreateDispatchedWorkerExecution(
		ctx, definition.WorkerID, runID, definition.ID, definition.Name, now,
	); err != nil {
		return nil, huma.Error500InternalServerError("Failed to create execution run", err)
	} else if !inserted {
		return nil, huma.Error500InternalServerError("Failed to create unique execution run", errors.New("run id already exists"))
	}

	session.trackExecution(runID)
	dispatch := workerprotocol.WorkerExecutionDispatch{
		RunID: runID, Origin: workerprotocol.DispatchOriginManual,
		TaskID: definition.ID, TaskName: definition.Name,
		Script: definition.Command,
	}
	if err := writeWorkerEnvelope(session.conn, "execution:dispatch", dispatch); err != nil {
		session.releaseExecution(runID)
		message := "dispatch_failed: controller could not deliver the manual execution: " + err.Error()
		srv.failScheduledWorkerExecution(*definition, runID, message, time.Now().UTC())
		return nil, huma.Error500InternalServerError("Failed to dispatch execution to assigned worker", err)
	}
	srv.publishWorkerExecutionUpdate(definition.WorkerID, runID, "dispatched", "")

	out := &WorkerExecutionRunNowOutput{}
	out.Body.RunID = runID
	out.Body.WorkerID = definition.WorkerID
	out.Body.ExecutionID = definition.ID
	out.Body.Status = "dispatched"
	out.Body.DispatchedAt = now
	return out, nil
}
