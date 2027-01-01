//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A run no SLA watches gets RUN_OVERDUE once it runs past its startedAt plus
// overdueAfter (the 1h expectedDuration and the 30m default grace). Both
// pipelines have the 08:00 deadline. "overdue-rerun" meets it at 06:00
// (SLA_MET), and late data at 07:00 starts a rerun of the date, which keeps
// that verdict. "overdue-live" starts at 06:00 and has no verdict yet. At
// 08:35 a watchdog pass publishes one RUN_OVERDUE for the rerun and none for
// the live run, past its overdue time but still under its SLA. The same pass
// sends the live run SLA_BREACH. A second pass adds none. The live run then
// completes, and its cancel step records the SLA_BREACH verdict and publishes
// no second SLA_BREACH.
func TestScenarioRunOverdue(t *testing.T) {
	const rerunID, liveID = "overdue-rerun", "overdue-live"
	start, date := startDay(t)
	at := func(hour, minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, minute, 0, 0, time.UTC)
	}
	for _, id := range []string{rerunID, liveID} {
		cfg := scenarioConfig(id)
		cfg.SLA = &types.SLAConfig{Deadline: slaDeadline, ExpectedDuration: slaExpected}
		putConfig(t, cfg)
	}
	jt, vp, jc := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)
	late, accepted, met := string(types.EventLateDataArrival), string(types.EventRerunAccepted), string(types.EventSLAMet)
	overdue := string(types.EventRunOverdue)

	invokeWatchdog(t)
	writeReady(t, rerunID, date)
	run1 := waitLaunch(t, rerunID, 1)
	reportJob(t, rerunID, date, run1, types.JobEventSuccess)
	waitCompleted(t, rerunID, date)
	waitExecutionDone(t, run1)
	waitEvents(t, rerunID, date, map[string]int{jt: 2, vp: 1, jc: 1, met: 1})
	writeReady(t, liveID, date)
	live := waitLaunch(t, liveID, 1)
	waitEvents(t, liveID, date, map[string]int{jt: 2, vp: 1})

	advanceTo(t, at(7, 0))
	writeSensor(t, rerunID, scenarioSensor, map[string]interface{}{"status": "ready", "date": date, "attempt": 2})
	run2 := waitLaunch(t, rerunID, 2)
	rerunning := map[string]int{jt: 3, vp: 2, jc: 1, met: 1, late: 1, accepted: 1}
	waitEvents(t, rerunID, date, rerunning)
	startedAt := triggerAttr(t, rerunID, date, "startedAt")
	started, err := time.Parse(time.RFC3339, startedAt)
	if err != nil {
		t.Fatalf("%s startedAt %q: %v", rerunID, startedAt, err)
	}

	advanceTo(t, at(8, 35))
	invokeWatchdog(t)
	rerunning[overdue] = 1
	waitEvents(t, rerunID, date, rerunning)
	assertDetails(t, rerunID, date, overdue, map[string]any{"source": "watchdog", "status": types.TriggerStatusRunning,
		"startedAt": startedAt, "overdueAfter": "1h30m0s", "overdueAt": started.Add(90 * time.Minute).Format(time.RFC3339)})
	invokeWatchdog(t)

	reportJob(t, rerunID, date, run2, types.JobEventSuccess)
	waitCompleted(t, rerunID, date)
	waitExecutionDone(t, run2)
	reportJob(t, liveID, date, live, types.JobEventSuccess)
	waitCompleted(t, liveID, date)
	waitExecutionDone(t, live)
	rerunning[jc] = 2
	waitEvents(t, rerunID, date, rerunning)
	waitEvents(t, liveID, date, map[string]int{jt: 2, vp: 1, jc: 1, string(types.EventSLABreach): 1})
	if got := triggerAttr(t, liveID, date, "slaVerdict"); got != string(types.EventSLABreach) {
		t.Fatalf("%s slaVerdict for %s = %q, want %s", liveID, date, got, types.EventSLABreach)
	}
}
