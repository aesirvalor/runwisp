// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package runtime

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestExternalScheduleUsesSharedCronWithoutLocalTaskDispatch(t *testing.T) {
	runner := &fakeTaskRunner{}
	scheduler := NewScheduler(runner, nil, time.UTC, nil)
	defer scheduler.Stop()

	calls := 0
	require.NoError(t, scheduler.AddExternalSchedule("worker:backup", "0 * * * *", func() {
		calls++
	}))
	scheduler.fireExternalOnce("worker:backup")

	require.Equal(t, 1, calls)
	require.Equal(t, 0, runner.triggerCount())
}

func TestExternalScheduleRejectsDuplicateIDAndCanBeRemoved(t *testing.T) {
	scheduler := NewScheduler(&fakeTaskRunner{}, nil, time.UTC, nil)
	defer scheduler.Stop()

	fire := func() {}
	require.NoError(t, scheduler.AddExternalSchedule("worker:backup", "0 * * * *", fire))
	require.Error(t, scheduler.AddExternalSchedule("worker:backup", "*/5 * * * *", fire))

	scheduler.RemoveExternalSchedule("worker:backup")
	require.NotPanics(t, func() { scheduler.fireExternalOnce("worker:backup") })
	require.NoError(t, scheduler.AddExternalSchedule("worker:backup", "*/5 * * * *", fire))
}

func TestExternalScheduleSuppressesDSTWallClockDuplicate(t *testing.T) {
	scheduler := NewScheduler(&fakeTaskRunner{}, nil, time.UTC, nil)
	defer scheduler.Stop()

	loc, err := time.LoadLocation("Europe/Bratislava")
	require.NoError(t, err)
	first := time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC)
	calls := 0
	require.NoError(t, scheduler.AddExternalSchedule("worker:dst", "0 2 * * *", func() {
		calls++
	}))
	external := scheduler.externalSchedules["worker:dst"]
	external.location = loc
	scheduler.externalSchedules["worker:dst"] = external

	scheduler.now = func() time.Time { return first }
	scheduler.fireExternalOnce("worker:dst")
	scheduler.now = func() time.Time { return first.Add(time.Hour) }
	scheduler.fireExternalOnce("worker:dst")

	require.Equal(t, 1, calls)
}
