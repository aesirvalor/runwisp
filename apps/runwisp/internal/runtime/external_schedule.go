// SPDX-FileCopyrightText: PoppyCake, s.r.o.
// SPDX-License-Identifier: GPL-3.0-or-later

package runtime

import (
	"fmt"
	"log/slog"
	"strings"
	"time"

	cron "github.com/netresearch/go-cron"
	"github.com/runwisp/runwisp/apps/runwisp/internal/crashguard"
	"github.com/runwisp/runwisp/apps/runwisp/internal/cronspec"
)

// externalSchedule is a controller-owned schedule that shares the daemon's
// cron engine but dispatches through its own callback instead of TaskManager.
type externalSchedule struct {
	entryID       cron.EntryID
	spec          string
	location      *time.Location
	fixedInterval bool
	fire          func()
}

// AddExternalSchedule registers a schedule owned by another runtime subsystem.
// It uses the same cron engine, timezone, and DST duplicate policy as local
// tasks, but never routes the firing through the local TaskManager.
func (scheduler *Scheduler) AddExternalSchedule(id, spec string, fire func()) error {
	id = strings.TrimSpace(id)
	if id == "" || strings.TrimSpace(spec) == "" || fire == nil {
		return fmt.Errorf("external schedule id, cron spec, and callback are required")
	}

	scheduler.mutex.Lock()
	defer scheduler.mutex.Unlock()
	if _, exists := scheduler.externalSchedules[id]; exists {
		return fmt.Errorf("external schedule %q already exists", id)
	}
	return scheduler.addExternalScheduleLocked(id, spec, fire)
}

func (scheduler *Scheduler) addExternalScheduleLocked(id, spec string, fire func()) error {
	schedule, err := cronspec.NewParser().Parse(spec)
	if err != nil {
		return err
	}
	loc := scheduler.location
	fixedInterval := cronspec.IsFixedInterval(schedule)
	entryID := scheduler.cron.Schedule(zonedSchedule{schedule, loc}, cron.FuncJob(func() {
		scheduler.fireExternalOnce(id)
	}))
	scheduler.externalSchedules[id] = externalSchedule{
		entryID: entryID, spec: spec, location: loc,
		fixedInterval: fixedInterval, fire: fire,
	}
	return nil
}

// RemoveExternalSchedule removes a controller-owned schedule. A callback that
// has not started yet will observe that the schedule is absent and do nothing.
func (scheduler *Scheduler) RemoveExternalSchedule(id string) {
	scheduler.mutex.Lock()
	defer scheduler.mutex.Unlock()
	if external, exists := scheduler.externalSchedules[id]; exists {
		scheduler.cron.Remove(external.entryID)
		delete(scheduler.externalSchedules, id)
	}
	delete(scheduler.externalFiredTicks, id)
}

func (scheduler *Scheduler) fireExternalOnce(id string) {
	defer crashguard.Guard()

	scheduler.mutex.Lock()
	external, exists := scheduler.externalSchedules[id]
	if !exists {
		scheduler.mutex.Unlock()
		return
	}
	nowLocal := scheduler.now().In(external.location)
	duplicate := false
	if !external.fixedInterval {
		fired, ok := scheduler.externalFiredTicks[id]
		if !ok {
			fired = &firedHour{}
			scheduler.externalFiredTicks[id] = fired
		}
		duplicate = fired.repeat(newWallSecond(nowLocal))
	}
	fire := external.fire
	scheduler.mutex.Unlock()

	if duplicate {
		slog.Info("Suppressed duplicate external cron firing on DST fall-back",
			"schedule", id,
			"wall_clock", nowLocal.Format("2006-01-02 15:04:05 MST"),
		)
		return
	}
	fire()
}

// GetExternalNextRun returns the next scheduled time for a Controller-owned
// external schedule, if it is registered and has a next tick.
func (scheduler *Scheduler) GetExternalNextRun(id string) *time.Time {
	scheduler.mutex.Lock()
	defer scheduler.mutex.Unlock()

	external, ok := scheduler.externalSchedules[id]
	if !ok {
		return nil
	}
	entry := scheduler.cron.Entry(external.entryID)
	if entry.Next.IsZero() {
		return nil
	}
	next := entry.Next.In(external.location)
	return &next
}
