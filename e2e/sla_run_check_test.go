//go:build e2e

package e2e

import (
	"fmt"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// An SLA alert checks its date when the watchdog sends it. Five pipelines
// share the 08:00 deadline. The 06:00 watchdog pass writes their RUN# rows,
// and the 07:00 pass sends every warning. Then one is moved off the date (its
// cron no longer fires that day and its RUN# row is deleted), one is switched
// to dry run before it starts, one starts its job and is switched to dry run
// while the job runs, and one starts and fails. The run in progress is a real
// run, so the 08:00 pass sends the breach for it, the untouched pipeline and
// the failed date. The failed date's breach problem clears on the first pass
// after the event sink opens it, so the 08:15 pass reminds only of its
// RETRY_EXHAUSTED (its level reminds every 10 minutes).
func TestScenarioSLAAlertChecksRun(t *testing.T) {
	const keptID, droppedID, dryID, startedID, failedID = "sla-run-kept", "sla-run-dropped", "sla-run-dry", "sla-run-started", "sla-run-failed"
	ids := []string{droppedID, dryID, startedID, keptID, failedID}
	start, date := startDay(t)
	putMapping(t, types.Mapping{Pipelines: map[string]types.PipelineLevel{failedID: {Criticality: types.LevelLow}},
		Levels: map[string]types.LevelConfig{types.LevelCritical: {Reminder: "24h"}, types.LevelHigh: {Reminder: "24h"},
			types.LevelLow: {Reminder: "10m"}, types.LevelNonCritical: {Reminder: "none"}}})
	t.Cleanup(func() { putMapping(t, types.Mapping{}) })
	at := func(hour, minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, minute, 0, 0, time.UTC)
	}
	config := func(id string) types.PipelineConfig {
		cfg := scenarioConfig(id)
		cfg.SLA = &types.SLAConfig{Deadline: slaDeadline, ExpectedDuration: slaExpected}
		return cfg
	}
	for _, id := range ids {
		putConfig(t, config(id))
	}
	warn, breach := string(types.EventSLAWarning), string(types.EventSLABreach)

	invokeWatchdog(t)
	advanceTo(t, at(7, 0))
	invokeWatchdog(t)
	for _, id := range ids {
		waitEvents(t, id, date, map[string]int{warn: 1})
	}

	dropped := config(droppedID)
	dropped.Schedule.Cron = fmt.Sprintf("0 23 %d * *", start.AddDate(0, 0, 1).Day())
	putConfig(t, dropped)
	deleteControlRow(t, types.PipelinePK(droppedID), types.RunSK(date))
	writeReady(t, startedID, date)
	runID := waitLaunch(t, startedID, 1)
	t.Cleanup(func() {
		ctx, cancel := callCtx()
		defer cancel()
		if _, err := sfnAPI.StopExecution(ctx, &sfn.StopExecutionInput{ExecutionArn: aws.String(executionARN(runID))}); err != nil {
			t.Errorf("stop execution %s: %v", runID, err)
		}
	})
	jt, vp, jf, ex := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobFailed), string(types.EventRetryExhausted)
	waitEvents(t, startedID, date, map[string]int{warn: 1, jt: 2, vp: 1})
	writeReady(t, failedID, date)
	reportJob(t, failedID, date, waitLaunch(t, failedID, 1), types.JobEventFail)
	waitFor(t, settleTimeout, failedID+" trigger row FAILED_FINAL", func() bool {
		return triggerStatus(t, failedID, date) == types.TriggerStatusFailedFinal
	})
	for _, id := range []string{dryID, startedID} {
		dry := config(id)
		dry.DryRun = true
		putConfig(t, dry)
	}
	advanceTo(t, at(8, 0))
	invokeWatchdog(t)

	assertTriggerStatus(t, startedID, date, types.TriggerStatusRunning)
	waitEvents(t, startedID, date, map[string]int{warn: 1, jt: 2, vp: 1, breach: 1}, []string{warn, breach})
	assertDetails(t, startedID, date, breach, slaDetail("watchdog", types.TriggerStatusRunning, at(8, 0)))
	waitAlerts(t, startedID, date, alert{startedID, date, warn}, alert{startedID, date, breach})
	waitEvents(t, keptID, date, map[string]int{warn: 1, breach: 1}, []string{warn, breach})
	waitAlerts(t, keptID, date, alert{keptID, date, warn}, alert{keptID, date, breach})
	for _, id := range []string{droppedID, dryID} {
		waitEvents(t, id, date, map[string]int{warn: 1})
		waitAlerts(t, id, date, alert{id, date, warn})
	}

	advanceTo(t, at(8, 15))
	invokeWatchdog(t)
	reminder := string(types.EventAlertReminder)
	waitEvents(t, failedID, date, map[string]int{warn: 1, jt: 2, vp: 1, jf: 1, ex: 1, breach: 1, reminder: 2},
		[]string{warn, breach})
	assertDetails(t, failedID, date, breach, slaDetail("watchdog", types.TriggerStatusFailedFinal, at(8, 0)))
	assertDetails(t, failedID, date, reminder, map[string]any{"problemType": ex}, map[string]any{"problemType": ex})
}
