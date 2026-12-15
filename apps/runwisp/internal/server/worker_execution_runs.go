// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/danielgtaylor/huma/v2"
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
)

type WorkerExecutionRunsInput struct {
	WorkerIDInput
	Limit  int        `query:"limit" default:"50" minimum:"1" maximum:"100"`
	Offset int        `query:"offset" default:"0" minimum:"0"`
	From   time.Time `query:"from" required:"false"`
	To     time.Time `query:"to" required:"false"`
}

type WorkerExecutionRunIDInput struct {
	WorkerIDInput
	RunID string `path:"runId" minLength:"1" maxLength:"128"`
}

type WorkerExecutionRunOutputInput struct {
	WorkerExecutionRunIDInput
	AfterSequence int64 `query:"afterSequence" default:"-1" minimum:"-1"`
	Limit         int   `query:"limit" default:"200" minimum:"1" maximum:"512"`
}

type WorkerExecutionRunResponse struct {
	RunID                        string     `json:"runId"`
	WorkerID                     string     `json:"workerId"`
	ExecutionID                  string     `json:"executionId"`
	ExecutionName                string     `json:"executionName"`
	Status                       string     `json:"status"`
	DispatchedAt                 time.Time  `json:"dispatchedAt"`
	AcceptedAt                   *time.Time `json:"acceptedAt,omitempty"`
	StartedAt                    *time.Time `json:"startedAt,omitempty"`
	LastHeartbeatAt              *time.Time `json:"lastHeartbeatAt,omitempty"`
	FinishedAt                   *time.Time `json:"finishedAt,omitempty"`
	ExitCode                     *int       `json:"exitCode,omitempty"`
	Error                        string     `json:"error,omitempty"`
	LastOutputSequence           int64      `json:"lastOutputSequence"`
	CompletionStatus             string     `json:"completionStatus,omitempty"`
	CompletionLastOutputSequence int64      `json:"completionLastOutputSequence"`
	RejectionCode                string     `json:"rejectionCode,omitempty"`
}

func workerExecutionRunResponse(rec storage.WorkerExecution) WorkerExecutionRunResponse {
	return WorkerExecutionRunResponse{
		RunID: rec.RunID, WorkerID: rec.WorkerID, ExecutionID: rec.TaskID,
		ExecutionName: rec.TaskName, Status: rec.Status, DispatchedAt: rec.DispatchedAt,
		AcceptedAt: rec.AcceptedAt, StartedAt: rec.StartedAt,
		LastHeartbeatAt: rec.LastHeartbeatAt, FinishedAt: rec.FinishedAt,
		ExitCode: rec.ExitCode, Error: rec.Error, LastOutputSequence: rec.LastOutputSequence,
		CompletionStatus:             rec.CompletionStatus,
		CompletionLastOutputSequence: rec.CompletionLastOutputSequence,
		RejectionCode:                rec.RejectionCode,
	}
}

type WorkerExecutionRunsOutput struct {
	Body struct {
		Items      []WorkerExecutionRunResponse `json:"items"`
		NextOffset *int                         `json:"nextOffset,omitempty"`
	}
}

type WorkerExecutionRunDetailOutput struct {
	Body WorkerExecutionRunResponse
}

type WorkerExecutionRunOutputChunksOutput struct {
	Body struct {
		Items []WorkerExecutionOutputChunkResponse `json:"items"`
	}
}

type WorkerExecutionOutputChunkResponse struct {
	Sequence int64  `json:"sequence"`
	Stream   string `json:"stream"`
	Data     string `json:"data"`
}

func (srv *Server) humaListWorkerExecutionRuns(ctx context.Context, input *WorkerExecutionRunsInput) (*WorkerExecutionRunsOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	if _, err := srv.workerDB.GetWorker(ctx, input.WorkerID); err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) {
			return nil, huma.Error404NotFound("Worker not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker", err)
	}
	var from, to *time.Time
	if !input.From.IsZero() {
		value := input.From
		from = &value
	}
	if !input.To.IsZero() {
		value := input.To
		to = &value
	}
	if from != nil && to != nil && !from.Before(*to) {
		return nil, huma.Error400BadRequest("from must be earlier than to")
	}
	items, err := srv.workerDB.ListWorkerExecutionsFiltered(ctx, input.WorkerID, input.Limit+1, input.Offset, from, to)
	if err != nil {
		return nil, huma.Error500InternalServerError("Failed to list worker execution runs", err)
	}
	out := &WorkerExecutionRunsOutput{}
	if len(items) > input.Limit {
		next := input.Offset + input.Limit
		out.Body.NextOffset = &next
		items = items[:input.Limit]
	}
	out.Body.Items = make([]WorkerExecutionRunResponse, 0, len(items))
	for _, item := range items {
		out.Body.Items = append(out.Body.Items, workerExecutionRunResponse(item))
	}
	return out, nil
}

func (srv *Server) humaGetWorkerExecutionRun(ctx context.Context, input *WorkerExecutionRunIDInput) (*WorkerExecutionRunDetailOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	rec, err := srv.workerDB.GetWorkerExecution(ctx, input.WorkerID, input.RunID)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerExecutionNotFound) {
			return nil, huma.Error404NotFound("Worker execution run not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker execution run", err)
	}
	return &WorkerExecutionRunDetailOutput{Body: workerExecutionRunResponse(*rec)}, nil
}

func (srv *Server) humaGetWorkerExecutionRunOutput(ctx context.Context, input *WorkerExecutionRunOutputInput) (*WorkerExecutionRunOutputChunksOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	chunks, err := srv.workerDB.ListWorkerExecutionOutput(ctx, input.WorkerID, input.RunID, input.AfterSequence, input.Limit)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerExecutionNotFound) {
			return nil, huma.Error404NotFound("Worker execution run not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker execution output", err)
	}
	out := &WorkerExecutionRunOutputChunksOutput{}
	out.Body.Items = make([]WorkerExecutionOutputChunkResponse, 0, len(chunks))
	for _, chunk := range chunks {
		out.Body.Items = append(out.Body.Items, WorkerExecutionOutputChunkResponse{
			Sequence: chunk.Sequence, Stream: chunk.Stream, Data: chunk.Data,
		})
	}
	return out, nil
}

func (srv *Server) registerWorkerExecutionRunRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "listWorkerExecutionRuns", Method: http.MethodGet,
		Path:    "/api/workers/{workerId}/runs",
		Summary: "List recent execution runs for a worker", Tags: []string{"Workers"},
	}, srv.humaListWorkerExecutionRuns)
	huma.Register(api, huma.Operation{
		OperationID: "getWorkerExecutionRun", Method: http.MethodGet,
		Path:    "/api/workers/{workerId}/runs/{runId}",
		Summary: "Get execution run status and timing", Tags: []string{"Workers"},
	}, srv.humaGetWorkerExecutionRun)
	huma.Register(api, huma.Operation{
		OperationID: "getWorkerExecutionRunOutput", Method: http.MethodGet,
		Path:    "/api/workers/{workerId}/runs/{runId}/output",
		Summary: "Read ordered stdout and stderr output chunks", Tags: []string{"Workers"},
	}, srv.humaGetWorkerExecutionRunOutput)
}
