// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package runtime

import "github.com/runwisp/runwisp/apps/runwisp/internal/model"

const (
	WorkerHousekeepingTaskName = "runwisp-housekeeping"
	WorkerRetentionHandlerName = "worker-execution-retention"
)

// NewWorkerHousekeepingTask returns the daemon-owned task that retains Worker
// execution history. Its internal execution definition is not accepted by the
// normal JSON execution parser and is never dispatched to a Worker.
func NewWorkerHousekeepingTask() *model.Task {
	return &model.Task{
		Name:          WorkerHousekeepingTaskName,
		Kind:          model.KindTask,
		Description:   "RunWisp Housekeeping: remove terminal Worker execution history older than 180 days.",
		Cron:          "0 0 1 * *",
		ManualTrigger: true,
		Autostart:     true,
		OnOverlap:     model.PolicySkip,
		ExecutionDef:  &model.InternalExecution{Handler: WorkerRetentionHandlerName},
	}
}

// IsSystemTask identifies a task whose lifecycle is owned by daemon code, not
// by runwisp.toml or a remote Station peer.
func IsSystemTask(task *model.Task) bool {
	if task == nil {
		return false
	}
	_, ok := task.ResolvedExecutionDef().(*model.InternalExecution)
	return ok
}
