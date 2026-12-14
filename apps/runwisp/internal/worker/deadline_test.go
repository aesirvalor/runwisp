// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package worker

import (
	"testing"
	"time"
)

func TestCalculateExecutionDeadlineUsesEarliestLimit(t *testing.T) {
	location := time.FixedZone("worker-local", 7*60*60)
	tests := []struct {
		name        string
		startedAt   time.Time
		taskTimeout time.Duration
		wantAt      time.Time
		wantReason  deadlineReason
	}{
		{
			name:       "six hour maximum",
			startedAt:  time.Date(2026, time.January, 10, 8, 0, 0, 0, location),
			wantAt:     time.Date(2026, time.January, 10, 14, 0, 0, 0, location),
			wantReason: deadlineMaxRuntime,
		},
		{
			name:       "next local midnight comes first",
			startedAt:  time.Date(2026, time.January, 10, 22, 0, 0, 0, location),
			wantAt:     time.Date(2026, time.January, 11, 0, 0, 0, 0, location),
			wantReason: deadlineDayBoundary,
		},
		{
			name:        "task timeout can shorten runtime",
			startedAt:   time.Date(2026, time.January, 10, 8, 0, 0, 0, location),
			taskTimeout: 30 * time.Minute,
			wantAt:      time.Date(2026, time.January, 10, 8, 30, 0, 0, location),
			wantReason:  deadlineTaskTimeout,
		},
		{
			name:        "day boundary beats task timeout",
			startedAt:   time.Date(2026, time.January, 10, 22, 0, 0, 0, location),
			taskTimeout: 3 * time.Hour,
			wantAt:      time.Date(2026, time.January, 11, 0, 0, 0, 0, location),
			wantReason:  deadlineDayBoundary,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, err := calculateExecutionDeadline(test.startedAt, test.taskTimeout, location)
			if err != nil {
				t.Fatal(err)
			}
			if !got.at.Equal(test.wantAt) || got.reason != test.wantReason {
				t.Fatalf("deadline = (%s, %q), want (%s, %q)", got.at, got.reason, test.wantAt, test.wantReason)
			}
		})
	}
}

func TestCalculateExecutionDeadlineUsesCalendarMidnightAcrossDST(t *testing.T) {
	location, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Skipf("timezone database unavailable: %v", err)
	}
	startedAt := time.Date(2026, time.March, 8, 0, 30, 0, 0, location)
	got, err := calculateExecutionDeadline(startedAt, 0, location)
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, time.March, 8, 7, 30, 0, 0, location)
	if !got.at.Equal(want) || got.reason != deadlineMaxRuntime {
		t.Fatalf("deadline = (%s, %q), want (%s, %q)", got.at, got.reason, want, deadlineMaxRuntime)
	}

	lateStart := time.Date(2026, time.March, 8, 23, 30, 0, 0, location)
	got, err = calculateExecutionDeadline(lateStart, 0, location)
	if err != nil {
		t.Fatal(err)
	}
	want = time.Date(2026, time.March, 9, 0, 0, 0, 0, location)
	if !got.at.Equal(want) || got.reason != deadlineDayBoundary {
		t.Fatalf("day deadline = (%s, %q), want (%s, %q)", got.at, got.reason, want, deadlineDayBoundary)
	}
}

func TestCalculateExecutionDeadlineRejectsInvalidInput(t *testing.T) {
	location := time.UTC
	if _, err := calculateExecutionDeadline(time.Time{}, 0, location); err == nil {
		t.Fatal("zero start time was accepted")
	}
	if _, err := calculateExecutionDeadline(time.Now(), 0, nil); err == nil {
		t.Fatal("nil timezone was accepted")
	}
	if _, err := calculateExecutionDeadline(time.Now(), -time.Second, location); err == nil {
		t.Fatal("negative task timeout was accepted")
	}
}
