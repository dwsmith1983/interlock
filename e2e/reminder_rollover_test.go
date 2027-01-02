//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A critical pipeline (10m reminders) on an hourly cron, whose runs never
// start: the 07:00:30 pass writes the RUN# rows from T08 on, the 08:05 pass
// publishes SCHEDULE_MISSED for T08 and the 08:15:30 pass one reminder of
// it. T09 reaches its 09:00 start-by, so the 09:00:30 pass deletes the T08
// problem row, sends no reminder for it and publishes T09's SCHEDULE_MISSED.
// The 09:15:30 pass reminds of T09 and not of T08.
func TestScenarioReminderRollover(t *testing.T) {
	const id = "reminder-rollover"
	start, date := startDay(t)
	putMapping(t, types.Mapping{Pipelines: map[string]types.PipelineLevel{id: {Criticality: types.LevelCritical}},
		Levels: map[string]types.LevelConfig{types.LevelCritical: {Reminder: "10m"}}})
	t.Cleanup(func() { putMapping(t, types.Mapping{}) })
	cfg := scenarioConfig(id)
	cfg.Schedule.Cron, cfg.Schedule.Trigger.Cutoff = "0 * * * *", ":30"
	putConfig(t, cfg)
	missed, reminder := string(types.EventScheduleMissed), string(types.EventAlertReminder)
	t08, t09 := date+"T08", date+"T09"
	pass := func(hour, minute, second int) { // seconds give the ticking mock clock slack both ways
		t.Helper()
		advanceTo(t, time.Date(start.Year(), start.Month(), start.Day(), hour, minute, second, 0, time.UTC))
		invokeWatchdog(t)
	}

	pass(7, 0, 30)
	pass(8, 5, 0)
	waitEvents(t, id, t08, map[string]int{missed: 1})
	pass(8, 15, 30)
	waitEvents(t, id, t08, map[string]int{missed: 1, reminder: 1}, []string{missed, reminder})
	assertDetails(t, id, t08, reminder, map[string]any{"problemType": missed, "reminder": float64(1)})

	pass(9, 0, 30)
	if row := problemRow(t, id, t08, missed); row != nil {
		t.Fatalf("%s %s problem row = %v after T09's start-by, want it deleted", t08, missed, row)
	}
	waitEvents(t, id, t09, map[string]int{missed: 1})
	waitFor(t, settleTimeout, t09+" "+missed+" problem row", func() bool { return problemRow(t, id, t09, missed) != nil })
	pass(9, 15, 30)
	waitEvents(t, id, t09, map[string]int{missed: 1, reminder: 1}, []string{missed, reminder})
	waitEvents(t, id, t08, map[string]int{missed: 1, reminder: 1})
	waitAlerts(t, id, t08, alert{id, t08, missed}, alert{id, t08, reminder})
}
