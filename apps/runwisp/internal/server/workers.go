// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package server

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/coder/websocket"
	"github.com/danielgtaylor/huma/v2"
	"github.com/go-chi/chi/v5"
	"github.com/oklog/ulid/v2"
	"github.com/runwisp/runwisp/apps/runwisp/internal/storage"
)

type WorkerCreateInput struct {
	Body struct {
		ID   string `json:"id" minLength:"1" maxLength:"128" pattern:"^[A-Za-z0-9][A-Za-z0-9._-]*$"`
		Name string `json:"name" minLength:"1" maxLength:"255"`
	}
}

type WorkerIDInput struct {
	WorkerID string `path:"workerId" minLength:"1" maxLength:"128" pattern:"^[A-Za-z0-9][A-Za-z0-9._-]*$"`
}

type WorkerCredentialIDInput struct {
	WorkerIDInput
	CredentialID string `path:"credentialId" minLength:"26" maxLength:"26" pattern:"^[0-9A-HJKMNP-TV-Z]{26}$"`
}

type WorkerCredentialOutput struct {
	CacheControl string `header:"Cache-Control"`
	Body         WorkerCredentialBody
}

type WorkerCredentialBody struct {
	WorkerID     string `json:"workerId"`
	CredentialID string `json:"credentialId"`
	Token        string `json:"token" doc:"Shown only once. Store securely; the Controller stores only its SHA-256 hash."`
}

type WorkersOutput struct {
	Body WorkersResponseBody
}

type WorkerOutput struct {
	Body WorkerResponse
}

type WorkerCredentialsOutput struct {
	Body WorkerCredentialsResponse
}

type WorkerCredentialsResponse struct {
	Items []WorkerCredentialResponse `json:"items"`
}

type WorkerCredentialResponse struct {
	ID         string     `json:"id"`
	CreatedAt  time.Time  `json:"createdAt"`
	LastUsedAt *time.Time `json:"lastUsedAt,omitempty"`
	RevokedAt  *time.Time `json:"revokedAt,omitempty"`
	Online     bool       `json:"online"`
}


type WorkersResponseBody struct {
	Items []WorkerResponse `json:"items"`
}

type WorkerResponse struct {
	ID               string                          `json:"id"`
	Name             string                          `json:"name"`
	Status           string                          `json:"status"`
	Version          string                          `json:"version"`
	OS               string                          `json:"os"`
	Arch             string                          `json:"arch"`
	Host             string                          `json:"host"`
	BootID           string                          `json:"bootId"`
	InventoryBootID  string                          `json:"inventoryBootId"`
	Concurrency      int                             `json:"concurrency"`
	Capabilities     []string                        `json:"capabilities"`
	ConnectedAt      *time.Time                      `json:"connectedAt,omitempty"`
	LastHeartbeatAt  *time.Time                      `json:"lastHeartbeatAt,omitempty"`
	ActiveCount      int                             `json:"activeCount"`
	Capacity         int                             `json:"capacity"`
	ActiveExecutions []storage.WorkerExecutionRecord `json:"activeExecutions"`
	DisconnectedAt   *time.Time                      `json:"disconnectedAt,omitempty"`
	DisconnectReason string                          `json:"disconnectReason,omitempty"`
	CreatedAt        time.Time                       `json:"createdAt"`
	UpdatedAt        time.Time                       `json:"updatedAt"`
}

func workerResponse(rec storage.WorkerRecord) WorkerResponse {
	return WorkerResponse{
		ID: rec.ID, Name: rec.Name, Status: rec.Status, Version: rec.Version,
		OS: rec.OS, Arch: rec.Arch, Host: rec.Host, BootID: rec.BootID,
		InventoryBootID: rec.InventoryBootID, Concurrency: rec.Concurrency,
		Capabilities: rec.Capabilities, ConnectedAt: rec.ConnectedAt,
		LastHeartbeatAt: rec.LastHeartbeatAt, ActiveCount: rec.ActiveCount,
		Capacity: rec.Capacity, ActiveExecutions: rec.ActiveExecutions,
		DisconnectedAt: rec.DisconnectedAt, DisconnectReason: rec.DisconnectReason,
		CreatedAt: rec.CreatedAt, UpdatedAt: rec.UpdatedAt,
	}
}

// newWorkerCredential returns a high-entropy, URL-safe bearer token. Only its
// SHA-256 digest is persisted; the plaintext is returned once to the operator.
func newWorkerCredential() (string, [32]byte, error) {
	var secret [32]byte
	if _, err := rand.Read(secret[:]); err != nil {
		return "", [32]byte{}, err
	}
	token := "rwk_" + base64.RawURLEncoding.EncodeToString(secret[:])
	return token, sha256.Sum256([]byte(token)), nil
}

func (srv *Server) workerManagementAllowed(ctx context.Context) error {
	if srv.workerDB == nil {
		return huma.Error503ServiceUnavailable("worker management is not configured")
	}
	if srv.noAuth && !IsLocalTrustedCtx(ctx) {
		return huma.Error409Conflict("worker credentials cannot be provisioned while RUNWISP_AUTH=off")
	}
	return nil
}

func (srv *Server) humaCreateWorker(ctx context.Context, input *WorkerCreateInput) (*WorkerCredentialOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	workerID := strings.TrimSpace(input.Body.ID)
	if workerID == "" {
		return nil, huma.Error400BadRequest("worker id is required")
	}
	name := strings.TrimSpace(input.Body.Name)
	if name == "" {
		return nil, huma.Error400BadRequest("worker name is required")
	}
	token, hash, err := newWorkerCredential()
	if err != nil {
		return nil, huma.Error500InternalServerError("Failed to generate worker credential", err)
	}
	credentialID := ulid.Make().String()
	if err := srv.workerDB.CreateWorker(ctx, workerID, credentialID, name, hash, time.Now().UTC()); err != nil {
		return nil, huma.Error500InternalServerError("Failed to create worker", err)
	}
	return &WorkerCredentialOutput{
		CacheControl: "no-store",
		Body:         WorkerCredentialBody{WorkerID: workerID, CredentialID: credentialID, Token: token},
	}, nil
}

func (srv *Server) humaListWorkers(ctx context.Context, _ *struct{}) (*WorkersOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	records, err := srv.workerDB.ListWorkers(ctx)
	if err != nil {
		return nil, huma.Error500InternalServerError("Failed to list workers", err)
	}
	items := make([]WorkerResponse, 0, len(records))
	for _, rec := range records {
		items = append(items, workerResponse(rec))
	}
	return &WorkersOutput{Body: WorkersResponseBody{Items: items}}, nil
}

func (srv *Server) humaGetWorker(ctx context.Context, input *WorkerIDInput) (*WorkerOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	record, err := srv.workerDB.GetWorker(ctx, input.WorkerID)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) {
			return nil, huma.Error404NotFound("Worker not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker", err)
	}
	return &WorkerOutput{Body: workerResponse(*record)}, nil
}


func (srv *Server) humaListWorkerCredentials(ctx context.Context, input *WorkerIDInput) (*WorkerCredentialsOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	records, err := srv.workerDB.ListWorkerCredentials(ctx, input.WorkerID)
	if err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) {
			return nil, huma.Error404NotFound("Worker not found")
		}
		return nil, huma.Error500InternalServerError("Failed to list worker credentials", err)
	}
	items := make([]WorkerCredentialResponse, 0, len(records))
	for _, record := range records {
		items = append(items, WorkerCredentialResponse{
			ID: record.ID, CreatedAt: record.CreatedAt,
			LastUsedAt: record.LastUsedAt, RevokedAt: record.RevokedAt, Online: record.Online,
		})
	}
	return &WorkerCredentialsOutput{Body: WorkerCredentialsResponse{Items: items}}, nil
}

func (srv *Server) humaCreateWorkerCredential(ctx context.Context, input *WorkerIDInput) (*WorkerCredentialOutput, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	if _, err := srv.workerDB.GetWorker(ctx, input.WorkerID); err != nil {
		if errors.Is(err, storage.ErrWorkerNotFound) {
			return nil, huma.Error404NotFound("Worker not found")
		}
		return nil, huma.Error500InternalServerError("Failed to fetch worker", err)
	}
	token, hash, err := newWorkerCredential()
	if err != nil {
		return nil, huma.Error500InternalServerError("Failed to generate worker credential", err)
	}
	credentialID := ulid.Make().String()
	if err := srv.workerDB.CreateWorkerCredential(ctx, input.WorkerID, credentialID, hash, time.Now().UTC()); err != nil {
		return nil, huma.Error500InternalServerError("Failed to create worker credential", err)
	}
	return &WorkerCredentialOutput{
		CacheControl: "no-store",
		Body:         WorkerCredentialBody{WorkerID: input.WorkerID, CredentialID: credentialID, Token: token},
	}, nil
}

func (srv *Server) humaRevokeWorkerCredential(ctx context.Context, input *WorkerCredentialIDInput) (*struct{}, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	if err := srv.workerDB.RevokeWorkerCredential(ctx, input.WorkerID, input.CredentialID, time.Now().UTC()); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, huma.Error404NotFound("Worker credential not found")
		}
		return nil, huma.Error500InternalServerError("Failed to revoke worker credential", err)
	}
	// Revocation also terminates a live session authenticated with this
	// credential. Other credentials for the same Worker remain unaffected.
	if active := srv.workerSession(input.WorkerID); active != nil &&
		active.credentialID == input.CredentialID && active.conn != nil {
		_ = active.conn.Close(websocket.StatusPolicyViolation, "worker credential revoked")
	}
	return nil, nil
}

func (srv *Server) humaRemoveWorkerCredential(ctx context.Context, input *WorkerCredentialIDInput) (*struct{}, error) {
	if err := srv.workerManagementAllowed(ctx); err != nil {
		return nil, err
	}
	if err := srv.workerDB.DeleteWorkerCredential(ctx, input.WorkerID, input.CredentialID); err != nil {
		if errors.Is(err, storage.ErrNotFound) {
			return nil, huma.Error404NotFound("Active worker credential not found")
		}
		return nil, huma.Error500InternalServerError("Failed to remove worker credential", err)
	}
	// Removing the credential invalidates and closes its current session.
	if active := srv.workerSession(input.WorkerID); active != nil &&
		active.credentialID == input.CredentialID && active.conn != nil {
		_ = active.conn.Close(websocket.StatusPolicyViolation, "worker credential removed")
	}
	return nil, nil
}

func (srv *Server) registerWorkerManagementRoutes(api huma.API) {
	huma.Register(api, huma.Operation{
		OperationID: "createWorker", Method: http.MethodPost, Path: "/api/workers",
		Summary: "Register a named worker profile and issue its first credential", Tags: []string{"Workers"},
		DefaultStatus: http.StatusCreated,
	}, srv.humaCreateWorker)
	huma.Register(api, huma.Operation{
		OperationID: "listWorkers", Method: http.MethodGet, Path: "/api/workers",
		Summary: "List registered workers and their latest reported state", Tags: []string{"Workers"},
	}, srv.humaListWorkers)
	huma.Register(api, huma.Operation{
		OperationID: "getWorker", Method: http.MethodGet, Path: "/api/workers/{workerId}",
		Summary: "Get a registered worker and its latest reported state", Tags: []string{"Workers"},
	}, srv.humaGetWorker)
	huma.Register(api, huma.Operation{
		OperationID: "listWorkerCredentials", Method: http.MethodGet, Path: "/api/workers/{workerId}/credentials",
		Summary: "List credential audit metadata for a worker", Tags: []string{"Workers"},
	}, srv.humaListWorkerCredentials)
	huma.Register(api, huma.Operation{
		OperationID: "createWorkerCredential", Method: http.MethodPost, Path: "/api/workers/{workerId}/credentials",
		Summary: "Issue an additional worker credential", Tags: []string{"Workers"},
		DefaultStatus: http.StatusCreated,
	}, srv.humaCreateWorkerCredential)
	huma.Register(api, huma.Operation{
		OperationID: "revokeWorkerCredential", Method: http.MethodDelete, Path: "/api/workers/{workerId}/credentials/{credentialId}",
		Summary: "Revoke a worker credential", Tags: []string{"Workers"},
		DefaultStatus: http.StatusNoContent,
	}, srv.humaRevokeWorkerCredential)
	huma.Register(api, huma.Operation{
		OperationID: "removeWorkerCredential", Method: http.MethodDelete, Path: "/api/workers/{workerId}/credentials/{credentialId}/remove",
		Summary: "Permanently remove an active worker credential", Tags: []string{"Workers"},
		DefaultStatus: http.StatusNoContent,
	}, srv.humaRemoveWorkerCredential)
	srv.registerWorkerExecutionDefinitionRoutes(api)
	srv.registerWorkerExecutionRunRoutes(api)
}

// registerWorkerSocketRoute keeps worker authentication separate from the
// operator's browser/API session middleware. The worker token is verified by
// the WebSocket handler itself.
func (srv *Server) registerWorkerSocketRoute(r chi.Router) {
	if srv.workerDB != nil {
		r.Get("/api/v1/worker/ws", srv.handleWorkerWebSocket)
	}
}
