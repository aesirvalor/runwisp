// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package runtime

import (
	"context"
	"log/slog"
	"time"
	"fmt"
)

const (
	workerExecutionRetention = 180 * 24 * time.Hour
	workerRetentionInterval  = 30 * 24 * time.Hour
	workerRetentionBatchSize = 250
)

// WorkerExecutionRetentionRepository is the bounded deletion operation needed
// by the Controller's Worker execution history cleaner.
type WorkerExecutionRetentionRepository interface {
	DeleteWorkerExecutionsBefore(context.Context, time.Time, int) (int64, error)
}

// WorkerExecutionRetentionCleaner removes terminal Worker execution history
// and its cascading output after the configured retention age.
type WorkerExecutionRetentionCleaner struct {
	db       WorkerExecutionRetentionRepository
	retention time.Duration
	interval  time.Duration
	cancel    context.CancelFunc
}

func NewWorkerExecutionRetentionCleaner(db WorkerExecutionRetentionRepository) *WorkerExecutionRetentionCleaner {
	return &WorkerExecutionRetentionCleaner{
		db: db, retention: workerExecutionRetention, interval: workerRetentionInterval,
	}
}

// Start performs a catch-up cleanup immediately, then checks monthly.
func (c *WorkerExecutionRetentionCleaner) Start() {
	ctx, cancel := context.WithCancel(context.Background())
	c.cancel = cancel
	c.clean(ctx)
	startTicker(ctx, c.interval, "Stopping Worker execution retention cleaner", c.clean)
}

func (c *WorkerExecutionRetentionCleaner) Stop() {
	if c.cancel != nil {
		c.cancel()
	}
}

func (c *WorkerExecutionRetentionCleaner) clean(ctx context.Context) {
	cutoff := time.Now().UTC().Add(-c.retention)
	var total int64
	for ctx.Err() == nil {
		deleted, err := c.db.DeleteWorkerExecutionsBefore(ctx, cutoff, workerRetentionBatchSize)
		if err != nil {
			slog.Error("Worker execution retention cleanup failed", "err", err)
			return
		}
		total += deleted
		if deleted < workerRetentionBatchSize {
			break
		}
	}
	if total > 0 {
		slog.Info("Worker execution retention cleanup complete", "deleted", total, "retention", c.retention)
	}
}
