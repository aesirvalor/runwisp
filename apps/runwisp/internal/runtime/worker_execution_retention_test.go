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
	cutoff time.Time
	limits []int
	calls  int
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
	require.Equal(t, 30*24*time.Hour, cleaner.interval)

	before := time.Now().UTC()
	cleaner.clean(context.Background())
	after := time.Now().UTC()

	require.Equal(t, 2, repo.calls)
	require.Equal(t, []int{workerRetentionBatchSize, workerRetentionBatchSize}, repo.limits)
	require.False(t, repo.cutoff.Before(before.Add(-180*24*time.Hour)))
	require.False(t, repo.cutoff.After(after.Add(-180*24*time.Hour)))
}
