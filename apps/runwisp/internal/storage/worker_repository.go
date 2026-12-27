// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// WorkerRecord is the Controller's durable view of a registered Worker.
// Credential material is deliberately absent.
type WorkerRecord struct {
	ID               string
	Name             string
	Status           string
	Version          string
	OS               string
	Arch             string
	Host             string
	BootID           string
	InventoryBootID  string
	Concurrency      int
	Capabilities     []string
	SessionID        string
	ConnectedAt      *time.Time
	LastHeartbeatAt  *time.Time
	ActiveCount      int
	Capacity         int
	ActiveExecutions []WorkerExecutionRecord
	DisconnectedAt   *time.Time
	DisconnectReason string
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// WorkerExecutionRecord is the small inventory entry reported by a Worker.
type WorkerExecutionRecord struct {
	ExecutionID string `json:"executionId"`
	Status      string `json:"status"`
}

// WorkerCredentialRecord is returned only for authentication lookup. The hash
// is never exposed through the worker management API.
type WorkerCredentialRecord struct {
	ID       string
	WorkerID string
	Revoked  bool
}

// WorkerCredentialInfo is safe credential audit metadata. It never contains
// token material or its stored hash.
type WorkerCredentialInfo struct {
	ID         string
	CreatedAt  time.Time
	LastUsedAt *time.Time
	RevokedAt  *time.Time
	Online     bool
}

var ErrWorkerNotFound = errors.New("worker not found")
var ErrWorkerCredentialInvalid = errors.New("invalid worker credential")
var ErrWorkerSessionStale = errors.New("worker session is no longer current")
var ErrWorkerSessionActive = errors.New("worker already has an active session")
var ErrWorkerCredentialLimit = errors.New("worker already has the maximum number of active credentials")

// CreateWorker persists a new worker identity and its first credential hash.
func (db *SQLiteDatabase) CreateWorker(ctx context.Context, workerID, credentialID, name string, tokenHash [sha256.Size]byte, now time.Time) error {
	if workerID == "" || credentialID == "" || name == "" {
		return fmt.Errorf("worker id, credential id, and name are required")
	}
	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `INSERT INTO workers (worker_id, name, created_at, updated_at) VALUES (?, ?, ?, ?)`, workerID, name, now.UTC(), now.UTC()); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO worker_credentials (credential_id, worker_id, token_hash, created_at) VALUES (?, ?, ?, ?)`, credentialID, workerID, tokenHash[:], now.UTC()); err != nil {
		return err
	}
	return tx.Commit()
}

// CreateWorkerCredential adds a credential to an existing worker identity.
func (db *SQLiteDatabase) CreateWorkerCredential(ctx context.Context, workerID, credentialID string, tokenHash [32]byte, now time.Time) error {
	if workerID == "" || credentialID == "" {
		return fmt.Errorf("worker id and credential id are required")
	}
	result, err := db.db.ExecContext(ctx, `INSERT INTO worker_credentials (credential_id, worker_id, token_hash, created_at)
		SELECT ?, ?, ?, ?
		WHERE EXISTS (SELECT 1 FROM workers WHERE worker_id=?)
		AND (SELECT COUNT(*) FROM worker_credentials WHERE worker_id=? AND revoked_at IS NULL) < 2`,
		credentialID, workerID, tokenHash[:], now.UTC(), workerID, workerID)
	if err != nil {
		return err
	}
	inserted, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if inserted == 1 {
		return nil
	}
	var exists int
	if err := db.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id=?)`, workerID).Scan(&exists); err != nil {
		return err
	}
	if exists == 0 {
		return ErrWorkerNotFound
	}
	return ErrWorkerCredentialLimit
}

// ListWorkerCredentials returns safe metadata for the worker's retained credentials.
// Online is true only for the credential bound to the worker's current online session.
func (db *SQLiteDatabase) ListWorkerCredentials(ctx context.Context, workerID string) ([]WorkerCredentialInfo, error) {
	if workerID == "" {
		return nil, fmt.Errorf("worker id is required")
	}
	var exists int
	if err := db.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id=?)`, workerID).Scan(&exists); err != nil {
		return nil, err
	}
	if exists == 0 {
		return nil, ErrWorkerNotFound
	}
	rows, err := db.db.QueryContext(ctx, `SELECT c.credential_id, c.created_at, c.last_used_at, c.revoked_at, (w.status='online' AND w.online_stat_session_cert_id=c.credential_id AND c.revoked_at IS NULL) FROM worker_credentials c JOIN workers w ON w.worker_id=c.worker_id WHERE c.worker_id=? ORDER BY c.created_at DESC, c.credential_id DESC`, workerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]WorkerCredentialInfo, 0)
	for rows.Next() {
		var item WorkerCredentialInfo
		var lastUsed, revoked sql.NullTime
		if err := rows.Scan(&item.ID, &item.CreatedAt, &lastUsed, &revoked, &item.Online); err != nil {
			return nil, err
		}
		if lastUsed.Valid {
			t := lastUsed.Time
			item.LastUsedAt = &t
		}
		if revoked.Valid {
			t := revoked.Time
			item.RevokedAt = &t
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

// AuthenticateWorkerCredential resolves a presented token hash to a worker.
// Revoked credentials are indistinguishable from unknown credentials.
func (db *SQLiteDatabase) AuthenticateWorkerCredential(ctx context.Context, token string) (WorkerCredentialRecord, error) {
	hash := sha256.Sum256([]byte(token))
	var rec WorkerCredentialRecord
	var revoked sql.NullTime
	err := db.db.QueryRowContext(ctx, `SELECT credential_id, worker_id, revoked_at FROM worker_credentials WHERE token_hash = ?`, hash[:]).Scan(&rec.ID, &rec.WorkerID, &revoked)
	if errors.Is(err, sql.ErrNoRows) {
		return WorkerCredentialRecord{}, ErrWorkerCredentialInvalid
	}
	if err != nil {
		return WorkerCredentialRecord{}, err
	}
	if revoked.Valid {
		return WorkerCredentialRecord{}, ErrWorkerCredentialInvalid
	}
	if _, err := db.db.ExecContext(ctx, `UPDATE worker_credentials SET last_used_at=? WHERE credential_id=? AND revoked_at IS NULL`, time.Now().UTC(), rec.ID); err != nil {
		return WorkerCredentialRecord{}, err
	}
	return rec, nil
}

// RevokeWorkerCredential revokes a credential and retains the two newest
// revoked records for this worker. Older revoked credentials are permanently
// deleted in the same transaction.
func (db *SQLiteDatabase) RevokeWorkerCredential(ctx context.Context, workerID, credentialID string, now time.Time) error {
	tx, err := db.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	result, err := tx.ExecContext(ctx, `UPDATE worker_credentials SET revoked_at = ? WHERE worker_id = ? AND credential_id = ? AND revoked_at IS NULL`, now.UTC(), workerID, credentialID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrNotFound
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM worker_credentials
		WHERE worker_id=? AND revoked_at IS NOT NULL
		AND credential_id NOT IN (
			SELECT credential_id FROM worker_credentials
			WHERE worker_id=? AND revoked_at IS NOT NULL
			ORDER BY revoked_at DESC, credential_id DESC LIMIT 2
		)`, workerID, workerID); err != nil {
		return err
	}
	return tx.Commit()
}

// RegisterWorkerSession atomically installs a session only when the registered
// worker is offline. A live session is never silently replaced.
func (db *SQLiteDatabase) RegisterWorkerSession(ctx context.Context, workerID, credentialID, sessionID, bootID, version, osName, arch, host string, concurrency int, capabilities []string, now time.Time) error {
	if concurrency < 1 || sessionID == "" || bootID == "" {
		return fmt.Errorf("invalid worker session metadata")
	}
	capJSON, err := json.Marshal(nonNilStrings(capabilities))
	if err != nil {
		return err
	}
	result, err := db.db.ExecContext(ctx, `UPDATE workers SET status='online', version=?, os=?, arch=?, host=?, boot_id=?, concurrency=?, capabilities_json=?, session_id=?, online_stat_session_cert_id=?, connected_at=?, last_heartbeat_at=?, disconnected_at=NULL, disconnect_reason='', updated_at=? WHERE worker_id=? AND status='offline' AND EXISTS (SELECT 1 FROM worker_credentials c WHERE c.worker_id=workers.worker_id AND c.credential_id=? AND c.revoked_at IS NULL)`,
		version, osName, arch, host, bootID, concurrency, string(capJSON), sessionID, credentialID, now.UTC(), now.UTC(), now.UTC(), workerID, credentialID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var exists int
		if err := db.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id=?)`, workerID).Scan(&exists); err != nil {
			return err
		}
		if exists == 0 {
			return ErrWorkerNotFound
		}
		var status string
		var credentialValid int
		if err := db.db.QueryRowContext(ctx, `SELECT status, EXISTS(SELECT 1 FROM worker_credentials WHERE worker_id=? AND credential_id=? AND revoked_at IS NULL) FROM workers WHERE worker_id=?`, workerID, credentialID, workerID).Scan(&status, &credentialValid); err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return ErrWorkerNotFound
			}
			return err
		}
		if credentialValid == 0 {
			return ErrWorkerCredentialInvalid
		}
		if status == "online" {
			return ErrWorkerSessionActive
		}
		return ErrWorkerSessionStale
	}
	return nil
}

// UpdateWorkerHeartbeat updates inventory only when sessionID still owns the
// worker identity. This prevents a superseded socket from overwriting a newer
// session's state.
func (db *SQLiteDatabase) UpdateWorkerHeartbeat(ctx context.Context, workerID, credentialID, sessionID, bootID string, activeCount, capacity int, active []WorkerExecutionRecord, now time.Time) error {
	if activeCount < 0 || capacity < 1 || activeCount != len(active) {
		return fmt.Errorf("invalid worker heartbeat inventory")
	}
	inventory, err := json.Marshal(nonNilWorkerExecutions(active))
	if err != nil {
		return err
	}
	result, err := db.db.ExecContext(ctx, `UPDATE workers SET last_heartbeat_at=?, active_count=?, capacity=?, active_executions_json=?, inventory_boot_id=?, updated_at=? WHERE worker_id=? AND session_id=? AND boot_id=? AND online_stat_session_cert_id=? AND status='online' AND EXISTS (SELECT 1 FROM worker_credentials c WHERE c.worker_id=workers.worker_id AND c.credential_id=workers.online_stat_session_cert_id AND c.revoked_at IS NULL)`,
		now.UTC(), activeCount, capacity, string(inventory), bootID, now.UTC(), workerID, sessionID, bootID, credentialID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		var revoked sql.NullTime
		err := db.db.QueryRowContext(ctx, `SELECT revoked_at FROM worker_credentials WHERE worker_id=? AND credential_id=?`, workerID, credentialID).Scan(&revoked)
		if errors.Is(err, sql.ErrNoRows) || (err == nil && revoked.Valid) {
			return ErrWorkerCredentialInvalid
		}
		if err != nil {
			return err
		}
		return ErrWorkerSessionStale
	}
	return nil
}

// UpdateWorkerConnectionHeartbeat persists a successful WebSocket ping/pong
// only while the supplied session and credential still own the online worker.
func (db *SQLiteDatabase) UpdateWorkerConnectionHeartbeat(ctx context.Context, workerID, credentialID, sessionID string, now time.Time) error {
	result, err := db.db.ExecContext(ctx, `UPDATE workers SET last_heartbeat_at=?, updated_at=?
		WHERE worker_id=? AND session_id=? AND online_stat_session_cert_id=? AND status='online'
		AND EXISTS (SELECT 1 FROM worker_credentials c WHERE c.worker_id=workers.worker_id
			AND c.credential_id=workers.online_stat_session_cert_id AND c.revoked_at IS NULL)`,
		now.UTC(), now.UTC(), workerID, sessionID, credentialID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrWorkerSessionStale
	}
	return nil
}

// ResetWorkerSessions marks every persisted online session offline when the
// Controller starts. WebSocket cleanup cannot run after a process crash or
// forced termination, so the durable status must not survive a process restart.
func (db *SQLiteDatabase) ResetWorkerSessions(ctx context.Context, now time.Time) (int64, error) {
	result, err := db.db.ExecContext(ctx, `UPDATE workers
		SET status='offline', session_id='', online_stat_session_cert_id='', disconnected_at=?,
			disconnect_reason='controller_restart', updated_at=?
		WHERE status='online'`, now.UTC(), now.UTC())
	if err != nil {
		return 0, err
	}
	return result.RowsAffected()
}

// DisconnectWorker marks the matching session offline. A stale connection
// cannot disconnect a replacement session.
func (db *SQLiteDatabase) DisconnectWorker(ctx context.Context, workerID, sessionID, reason string, now time.Time) error {
	result, err := db.db.ExecContext(ctx, `UPDATE workers SET status='offline', online_stat_session_cert_id='', disconnected_at=?, disconnect_reason=?, updated_at=? WHERE worker_id=? AND session_id=? AND status='online'`,
		now.UTC(), reason, now.UTC(), workerID, sessionID)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrWorkerSessionStale
	}
	return nil
}

// MarkWorkerOfflineIfHeartbeatExpired applies the heartbeat timeout without
// touching a worker that has already reconnected and changed sessions.
func (db *SQLiteDatabase) MarkWorkerOfflineIfHeartbeatExpired(ctx context.Context, workerID, sessionID string, cutoff, now time.Time) (bool, error) {
	result, err := db.db.ExecContext(ctx, `UPDATE workers SET status='offline', online_stat_session_cert_id='', disconnected_at=?, disconnect_reason='heartbeat_timeout', updated_at=? WHERE worker_id=? AND session_id=? AND status='online' AND last_heartbeat_at < ?`,
		now.UTC(), now.UTC(), workerID, sessionID, cutoff.UTC())
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n > 0, err
}

// GetWorker returns the durable worker state by identity.
func (db *SQLiteDatabase) GetWorker(ctx context.Context, workerID string) (*WorkerRecord, error) {
	row := db.db.QueryRowContext(ctx, `SELECT worker_id, name, status, version, os, arch, host, boot_id, inventory_boot_id, concurrency, capabilities_json, session_id, connected_at, last_heartbeat_at, active_count, capacity, active_executions_json, disconnected_at, disconnect_reason, created_at, updated_at FROM workers WHERE worker_id=?`, workerID)
	rec, err := scanWorker(row)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrWorkerNotFound
	}
	return rec, err
}

// ListWorkers returns worker records ordered by creation time.
func (db *SQLiteDatabase) ListWorkers(ctx context.Context) ([]WorkerRecord, error) {
	rows, err := db.db.QueryContext(ctx, `SELECT worker_id, name, status, version, os, arch, host, boot_id, inventory_boot_id, concurrency, capabilities_json, session_id, connected_at, last_heartbeat_at, active_count, capacity, active_executions_json, disconnected_at, disconnect_reason, created_at, updated_at FROM workers ORDER BY created_at, worker_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var workers []WorkerRecord
	for rows.Next() {
		rec, err := scanWorker(rows)
		if err != nil {
			return nil, err
		}
		workers = append(workers, *rec)
	}
	return workers, rows.Err()
}

type workerScanner interface {
	Scan(dest ...any) error
}

func scanWorker(row workerScanner) (*WorkerRecord, error) {
	var rec WorkerRecord
	var capabilities, executions string
	var connected, heartbeat, disconnected sql.NullTime
	if err := row.Scan(&rec.ID, &rec.Name, &rec.Status, &rec.Version, &rec.OS, &rec.Arch, &rec.Host, &rec.BootID, &rec.InventoryBootID, &rec.Concurrency, &capabilities, &rec.SessionID, &connected, &heartbeat, &rec.ActiveCount, &rec.Capacity, &executions, &disconnected, &rec.DisconnectReason, &rec.CreatedAt, &rec.UpdatedAt); err != nil {
		return nil, err
	}
	if err := json.Unmarshal([]byte(capabilities), &rec.Capabilities); err != nil {
		return nil, fmt.Errorf("decode worker capabilities: %w", err)
	}
	if err := json.Unmarshal([]byte(executions), &rec.ActiveExecutions); err != nil {
		return nil, fmt.Errorf("decode worker execution inventory: %w", err)
	}
	if connected.Valid {
		t := connected.Time
		rec.ConnectedAt = &t
	}
	if heartbeat.Valid {
		t := heartbeat.Time
		rec.LastHeartbeatAt = &t
	}
	if disconnected.Valid {
		t := disconnected.Time
		rec.DisconnectedAt = &t
	}
	return &rec, nil
}

func nonNilStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

func nonNilWorkerExecutions(values []WorkerExecutionRecord) []WorkerExecutionRecord {
	if values == nil {
		return []WorkerExecutionRecord{}
	}
	return values
}
