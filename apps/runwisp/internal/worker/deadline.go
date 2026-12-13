// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"fmt"
	"time"
)

const maxExecutionRuntime = 6 * time.Hour

type deadlineReason string

const (
	deadlineTaskTimeout deadlineReason = "task timeout exceeded"
	deadlineMaxRuntime  deadlineReason = "execution exceeded the six-hour maximum runtime"
	deadlineDayBoundary deadlineReason = "execution reached the Worker machine's next local day"
)

type executionDeadline struct {
	at     time.Time
	reason deadlineReason
}

// calculateExecutionDeadline returns the earliest applicable deadline.
// The day boundary is calculated as the next calendar midnight in the
// Worker machine's local timezone, rather than adding a fixed 24 hours.
func calculateExecutionDeadline(startedAt time.Time, taskTimeout time.Duration, location *time.Location) (executionDeadline, error) {
	if startedAt.IsZero() {
		return executionDeadline{}, fmt.Errorf("execution start time is required")
	}
	if location == nil {
		return executionDeadline{}, fmt.Errorf("Worker local timezone is required")
	}
	if taskTimeout < 0 {
		return executionDeadline{}, fmt.Errorf("task timeout must not be negative")
	}

	localStart := startedAt.In(location)
	nextDay := time.Date(
		localStart.Year(), localStart.Month(), localStart.Day()+1,
		0, 0, 0, 0, location,
	)

	deadline := executionDeadline{
		at:     localStart.Add(maxExecutionRuntime),
		reason: deadlineMaxRuntime,
	}
	if nextDay.Before(deadline.at) {
		deadline = executionDeadline{at: nextDay, reason: deadlineDayBoundary}
	}
	if taskTimeout > 0 {
		taskDeadline := startedAt.Add(taskTimeout)
		if taskDeadline.Before(deadline.at) {
			deadline = executionDeadline{at: taskDeadline, reason: deadlineTaskTimeout}
		}
	}
	return deadline, nil
}
