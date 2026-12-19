// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package runtime

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type workerRetentionRepoStub struct {
	cutoff     time.Time
	limits     []int
	calls      int
	countCalls int
}

func (s *workerRetentionRepoStub) CountWorkerExecutionRetentionRecords(context.Context) (int64, int64, error) {
	s.countCalls++
	if s.countCalls == 1 {
		return 300, 500, nil
	}
	return 97, 450, nil
}

func (s *workerRetentionRepoStub) DeleteWorkerExecutionsBefore(_ context.Context, cutoff time.Time, limit int) (int64, error) {
	s.cutoff = cutoff
	s.limits = append(s.limits, limit)
	s.calls++
	if s.calls == 1 {
		return int64(limit), nil
	}
	return 3, nil
}

func TestWorkerExecutionRetentionCleanerUsesSixMonthsAndBoundedBatches(t *testing.T) {
	repo := &workerRetentionRepoStub{}
	cleaner := NewWorkerExecutionRetentionCleaner(repo)
	require.Equal(t, 180*24*time.Hour, cleaner.retention)

	before := time.Now().UTC()
	report, err := cleaner.Clean(context.Background())
	require.NoError(t, err)
	require.Equal(t, WorkerExecutionRetentionCounts{Executions: 300, OutputRecords: 500}, report.Before)
	require.Equal(t, WorkerExecutionRetentionCounts{Executions: 97, OutputRecords: 450}, report.After)
	require.EqualValues(t, 253, report.DeletedExecutions)
	require.EqualValues(t, 50, report.DeletedOutputRows)
	require.Contains(t, report.String(), "Execution records: 300")
	require.Contains(t, report.String(), "Output records:    450")
	after := time.Now().UTC()

	require.Equal(t, 2, repo.calls)
	require.Equal(t, 2, repo.countCalls)
	require.Equal(t, []int{workerRetentionBatchSize, workerRetentionBatchSize}, repo.limits)
	require.False(t, repo.cutoff.Before(before.Add(-180*24*time.Hour)))
	require.False(t, repo.cutoff.After(after.Add(-180*24*time.Hour)))
}
