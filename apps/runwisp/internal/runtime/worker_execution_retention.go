// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package runtime

import (
	"context"
	"log/slog"
	"time"
)

const (
	workerExecutionRetention = 180 * 24 * time.Hour
	workerRetentionBatchSize = 250
)

// WorkerExecutionRetentionRepository is the bounded deletion operation needed
// by the Controller's Worker execution history cleaner.
type WorkerExecutionRetentionRepository interface {
	DeleteWorkerExecutionsBefore(context.Context, time.Time, int) (int64, error)
}

// WorkerExecutionRetentionCleaner removes terminal Worker execution history
// and its cascading output after the configured retention age. Scheduling is
// deliberately owned by the visible RunWisp Housekeeping task.
type WorkerExecutionRetentionCleaner struct {
	db        WorkerExecutionRetentionRepository
	retention time.Duration
}

func NewWorkerExecutionRetentionCleaner(db WorkerExecutionRetentionRepository) *WorkerExecutionRetentionCleaner {
	return &WorkerExecutionRetentionCleaner{db: db, retention: workerExecutionRetention}
}

// Clean performs one catch-up or scheduled cleanup, deleting in bounded
// batches. It stops promptly when the task is cancelled.
func (c *WorkerExecutionRetentionCleaner) Clean(ctx context.Context) error {
	cutoff := time.Now().UTC().Add(-c.retention)
	var total int64
	for ctx.Err() == nil {
		deleted, err := c.db.DeleteWorkerExecutionsBefore(ctx, cutoff, workerRetentionBatchSize)
		if err != nil {
			slog.Error("Worker execution retention cleanup failed", "err", err)
			return err
		}
		total += deleted
		if deleted < workerRetentionBatchSize {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if total > 0 {
		slog.Info("Worker execution retention cleanup complete", "deleted", total, "retention", c.retention)
	}
	return nil
}
