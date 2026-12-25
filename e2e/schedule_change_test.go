//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestScenarioScheduleChange: a daily cron pipeline on the default
// schedule.period, previous, expects each date's run at the cron time on the
// next day. The 06:00 pass writes the RUN# rows: yesterday's run (start-by
// 08:00 today) and the runs from today on. Yesterday's run starts and
// completes. The cron then moves to 09:00, and the 06:10 pass rewrites the
// runs not started: today's start-by moves from 08:00 to 09:00 tomorrow,
// while yesterday's keeps 08:00 today. The 09:05 pass today publishes
// nothing, and the 09:05 pass tomorrow one SCHEDULE_MISSED for today with
// tomorrow's 09:00. Today's job then starts late and completes, and a later
// pass adds nothing.
func TestScenarioScheduleChange(t *testing.T) {
	const id = "schedule-change"
	start, date := startDay(t)
	yesterday := start.AddDate(0, 0, -1).Format(smokeDateLayout)
	at := func(day, hour, minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day()+day, hour, minute, 0, 0, time.UTC)
	}
	cfg := scenarioConfig(id)
	cfg.Schedule.Cron, cfg.Schedule.Period = "0 8 * * *", ""
	cfg.Schedule.Trigger.CutoffDayOffset = 1 // after the next day's start-by
	putConfig(t, cfg)
	invokeWatchdog(t)
	assertStartBy(t, id, yesterday, at(0, 8, 0))
	assertStartBy(t, id, date, at(1, 8, 0))
	run := func(date string, n int) {
		t.Helper()
		writeReady(t, id, date)
		reportJob(t, id, date, waitLaunch(t, id, n), types.JobEventSuccess)
		waitCompleted(t, id, date)
	}
	run(yesterday, 1)

	cfg.Schedule.Cron = "0 9 * * *"
	putConfig(t, cfg)
	advanceTo(t, at(0, 6, 10)) // past the watchdog's 5 minute config cache
	invokeWatchdog(t)
	assertStartBy(t, id, yesterday, at(0, 8, 0))
	assertStartBy(t, id, date, at(1, 9, 0))

	advanceTo(t, at(0, 9, 5))
	invokeWatchdog(t)
	advanceTo(t, at(1, 9, 5))
	invokeWatchdog(t)
	missed := string(types.EventScheduleMissed)
	waitEvents(t, id, date, map[string]int{missed: 1})
	assertDetails(t, id, date, missed, map[string]any{"startBy": at(1, 9, 0).Format(time.RFC3339)})

	run(date, 2)
	advanceTo(t, at(1, 9, 10))
	invokeWatchdog(t)
	jt, vp, jc := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)
	waitEvents(t, id, date, map[string]int{missed: 1, jt: 2, vp: 1, jc: 1}, []string{missed, vp, jc})
	waitAlerts(t, id, date, alert{id, date, missed}, alert{id, date, jc})
}

// assertStartBy fails unless the pipeline's RUN# rows for date are one row
// whose startBy is want.
func assertStartBy(t *testing.T, pipeline, date string, want time.Time) {
	t.Helper()
	ctx, cancel := callCtx()
	defer cancel()
	runs, err := (&store.Store{Client: ddb, ControlTable: controlTable}).ListRunsConsistent(ctx, pipeline, date, date)
	if err != nil || len(runs) != 1 || !runs[0].StartBy.Equal(want) {
		t.Fatalf("%s RUN# rows for %s = %+v (%v), want one with startBy %s", pipeline, date, runs, err, want.Format(time.RFC3339))
	}
}
