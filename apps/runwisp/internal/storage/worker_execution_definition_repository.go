// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package storage

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// WorkerExecutionDefinition is a durable Controller-side schedule and command
// assigned to exactly one registered Worker.
type WorkerExecutionDefinition struct {
	ID        string
	WorkerID  string
	Name      string
	Cron      string
	Command   string
	Enabled   bool
	CreatedAt time.Time
	UpdatedAt time.Time
}

var ErrWorkerExecutionDefinitionNotFound = errors.New("worker execution definition not found")

func (db *SQLiteDatabase) CreateWorkerExecutionDefinition(ctx context.Context, definition WorkerExecutionDefinition, now time.Time) error {
	if definition.ID == "" || definition.WorkerID == "" || definition.Name == "" ||
		definition.Cron == "" || definition.Command == "" {
		return fmt.Errorf("execution id, worker id, name, cron, and command are required")
	}
	if err := db.requireWorkerExecutionWorker(ctx, definition.WorkerID); err != nil {
		return err
	}
	at := now.UTC().UnixMilli()
	enabled := 0
	if definition.Enabled {
		enabled = 1
	}
	_, err := db.db.ExecContext(ctx, `INSERT INTO worker_execution_definitions
		(execution_id, worker_id, name, cron, command, enabled, created_at_ms, updated_at_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		definition.ID, definition.WorkerID, definition.Name, definition.Cron,
		definition.Command, enabled, at, at)
	return err
}

func (db *SQLiteDatabase) GetWorkerExecutionDefinition(ctx context.Context, executionID string) (*WorkerExecutionDefinition, error) {
	var definition WorkerExecutionDefinition
	var enabled int
	var createdAt, updatedAt int64
	err := db.db.QueryRowContext(ctx, `SELECT execution_id, worker_id, name, cron, command,
		enabled, created_at_ms, updated_at_ms
		FROM worker_execution_definitions WHERE execution_id=?`, executionID).Scan(
		&definition.ID, &definition.WorkerID, &definition.Name, &definition.Cron,
		&definition.Command, &enabled, &createdAt, &updatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrWorkerExecutionDefinitionNotFound
	}
	if err != nil {
		return nil, err
	}
	definition.Enabled = enabled != 0
	definition.CreatedAt = time.UnixMilli(createdAt).UTC()
	definition.UpdatedAt = time.UnixMilli(updatedAt).UTC()
	return &definition, nil
}

func (db *SQLiteDatabase) ListWorkerExecutionDefinitions(ctx context.Context) ([]WorkerExecutionDefinition, error) {
	rows, err := db.db.QueryContext(ctx, `SELECT execution_id, worker_id, name, cron, command,
		enabled, created_at_ms, updated_at_ms
		FROM worker_execution_definitions ORDER BY name, execution_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	definitions := make([]WorkerExecutionDefinition, 0)
	for rows.Next() {
		var definition WorkerExecutionDefinition
		var enabled int
		var createdAt, updatedAt int64
		if err := rows.Scan(&definition.ID, &definition.WorkerID, &definition.Name,
			&definition.Cron, &definition.Command, &enabled, &createdAt, &updatedAt); err != nil {
			return nil, err
		}
		definition.Enabled = enabled != 0
		definition.CreatedAt = time.UnixMilli(createdAt).UTC()
		definition.UpdatedAt = time.UnixMilli(updatedAt).UTC()
		definitions = append(definitions, definition)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return definitions, nil
}

func (db *SQLiteDatabase) UpdateWorkerExecutionDefinition(ctx context.Context, definition WorkerExecutionDefinition, now time.Time) error {
	if definition.ID == "" || definition.WorkerID == "" || definition.Name == "" ||
		definition.Cron == "" || definition.Command == "" {
		return fmt.Errorf("execution id, worker id, name, cron, and command are required")
	}
	if err := db.requireWorkerExecutionWorker(ctx, definition.WorkerID); err != nil {
		return err
	}
	enabled := 0
	if definition.Enabled {
		enabled = 1
	}
	result, err := db.db.ExecContext(ctx, `UPDATE worker_execution_definitions
		SET worker_id=?, name=?, cron=?, command=?, enabled=?, updated_at_ms=?
		WHERE execution_id=?`, definition.WorkerID, definition.Name, definition.Cron,
		definition.Command, enabled, now.UTC().UnixMilli(), definition.ID)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed == 0 {
		return ErrWorkerExecutionDefinitionNotFound
	}
	return nil
}

func (db *SQLiteDatabase) DeleteWorkerExecutionDefinition(ctx context.Context, executionID string) error {
	result, err := db.db.ExecContext(ctx, `DELETE FROM worker_execution_definitions WHERE execution_id=?`, executionID)
	if err != nil {
		return err
	}
	changed, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if changed == 0 {
		return ErrWorkerExecutionDefinitionNotFound
	}
	return nil
}


// requireWorkerExecutionWorker keeps assignment validation explicit instead
// of relying solely on SQLite foreign-key enforcement for a connection.
func (db *SQLiteDatabase) requireWorkerExecutionWorker(ctx context.Context, workerID string) error {
	var exists int
	if err := db.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM workers WHERE worker_id=?)`, workerID).Scan(&exists); err != nil {
		return err
	}
	if exists == 0 {
		return ErrWorkerNotFound
	}
	return nil
}
