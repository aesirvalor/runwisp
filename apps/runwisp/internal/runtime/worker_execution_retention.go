// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package runtime

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

const (
	workerExecutionRetention = 180 * 24 * time.Hour
	workerRetentionBatchSize = 250
)

// WorkerExecutionRetentionCounts reports the total stored Worker execution
// metadata and output rows, including records that are not eligible for deletion.
type WorkerExecutionRetentionCounts struct {
	Executions    int64
	OutputRecords int64
}

// WorkerExecutionRetentionReport summarizes one cleanup pass.
type WorkerExecutionRetentionReport struct {
	Before            WorkerExecutionRetentionCounts
	After             WorkerExecutionRetentionCounts
	DeletedExecutions int64
	DeletedOutputRows int64
	Retention         time.Duration
	Cutoff            time.Time
}

// String formats a concise report for the task's captured output.
func (r WorkerExecutionRetentionReport) String() string {
	return fmt.Sprintf(
		"Worker execution retention cleanup\nRetention period: %s\nCutoff: %s\n\nBefore cleanup:\n  Execution records: %d\n  Output records:    %d\n\nDeleted:\n  Execution records: %d\n  Output records:    %d\n\nAfter cleanup:\n  Execution records: %d\n  Output records:    %d\n\nStatus: completed\n",
		r.Retention, r.Cutoff.Format(time.RFC3339), r.Before.Executions, r.Before.OutputRecords,
		r.DeletedExecutions, r.DeletedOutputRows, r.After.Executions, r.After.OutputRecords,
	)
}

// WorkerExecutionRetentionRepository is the bounded deletion operation needed
// by the Controller's Worker execution history cleaner.
type WorkerExecutionRetentionRepository interface {
	CountWorkerExecutionRetentionRecords(context.Context) (executions int64, outputRecords int64, err error)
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
func (c *WorkerExecutionRetentionCleaner) Clean(ctx context.Context) (WorkerExecutionRetentionReport, error) {
	cutoff := time.Now().UTC().Add(-c.retention)
	beforeExecutions, beforeOutput, err := c.db.CountWorkerExecutionRetentionRecords(ctx)
	if err != nil {
		return WorkerExecutionRetentionReport{}, fmt.Errorf("count Worker execution records before cleanup: %w", err)
	}
	before := WorkerExecutionRetentionCounts{Executions: beforeExecutions, OutputRecords: beforeOutput}

	var deletedExecutions int64
	for ctx.Err() == nil {
		deleted, err := c.db.DeleteWorkerExecutionsBefore(ctx, cutoff, workerRetentionBatchSize)
		if err != nil {
			slog.Error("Worker execution retention cleanup failed", "err", err)
			return WorkerExecutionRetentionReport{}, err
		}
		deletedExecutions += deleted
		if deleted < workerRetentionBatchSize {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return WorkerExecutionRetentionReport{}, err
	}

	afterExecutions, afterOutput, err := c.db.CountWorkerExecutionRetentionRecords(ctx)
	if err != nil {
		return WorkerExecutionRetentionReport{}, fmt.Errorf("count Worker execution records after cleanup: %w", err)
	}
	after := WorkerExecutionRetentionCounts{Executions: afterExecutions, OutputRecords: afterOutput}
	report := WorkerExecutionRetentionReport{
		Before: before, After: after,
		DeletedExecutions: deletedExecutions,
		DeletedOutputRows: before.OutputRecords - after.OutputRecords,
		Retention:         c.retention, Cutoff: cutoff,
	}
	slog.Info("Worker execution retention cleanup complete",
		"before_executions", before.Executions, "before_output_records", before.OutputRecords,
		"deleted_executions", report.DeletedExecutions, "deleted_output_records", report.DeletedOutputRows,
		"after_executions", after.Executions, "after_output_records", after.OutputRecords,
		"retention", c.retention)
	return report, nil
}
