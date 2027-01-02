//go:build e2e

package e2e

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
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
// the failed date. No run of the failed date succeeded, so its breach problem
// stays open, and the 08:15 pass reminds of it beside its RETRY_EXHAUSTED (its
// level reminds every 10 minutes).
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
	waitEvents(t, failedID, date, map[string]int{warn: 1, jt: 2, vp: 1, jf: 1, ex: 1, breach: 1, reminder: 3},
		[]string{warn, breach})
	assertDetails(t, failedID, date, breach, slaDetail("watchdog", types.TriggerStatusFailedFinal, at(8, 0)))
	assertReminded(t, failedID, date, ex, ex, breach)
}

// A pipeline with the 08:00 deadline (critical, 10m reminders) fails its only
// run at 07:55, so its date is FAILED_FINAL at the breach. The 08:00 pass
// sends SLA_BREACH and the 08:10:30 pass a reminder of it beside one of the
// RETRY_EXHAUSTED. A RERUN_REQUEST then runs the date again and the job
// succeeds, so the 08:20:30 pass deletes both problem rows.
func TestScenarioSLABreachRemindsAfterFailedRun(t *testing.T) {
	const id = "sla-failed-reminds"
	start, date := startDay(t)
	at := func(hour, minute, second int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, minute, second, 0, time.UTC)
	}
	putMapping(t, types.Mapping{Pipelines: map[string]types.PipelineLevel{id: {Criticality: types.LevelCritical}},
		Levels: map[string]types.LevelConfig{types.LevelCritical: {Reminder: "10m"}}})
	t.Cleanup(func() { putMapping(t, types.Mapping{}) })
	cfg := scenarioConfig(id)
	cfg.SLA = &types.SLAConfig{Deadline: slaDeadline, ExpectedDuration: slaExpected}
	putConfig(t, cfg)
	warn, breach, ex := string(types.EventSLAWarning), string(types.EventSLABreach), string(types.EventRetryExhausted)
	jt, vp, jf := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobFailed)

	invokeWatchdog(t)
	watchdogAt(t, at(7, 0, 0))
	advanceTo(t, at(7, 55, 0))
	writeReady(t, id, date)
	reportJob(t, id, date, waitLaunch(t, id, 1), types.JobEventFail)
	waitFor(t, settleTimeout, id+" trigger row FAILED_FINAL", func() bool {
		return triggerStatus(t, id, date) == types.TriggerStatusFailedFinal
	})
	watchdogAt(t, at(8, 0, 0))
	waitEvents(t, id, date, map[string]int{warn: 1, jt: 2, vp: 1, jf: 1, ex: 1, breach: 1}, []string{warn, breach})
	waitFor(t, settleTimeout, id+" "+breach+" problem row", func() bool { return problemRow(t, id, date, breach) != nil })
	watchdogAt(t, at(8, 10, 30))
	reminder := string(types.EventAlertReminder)
	waitEvents(t, id, date, map[string]int{warn: 1, jt: 2, vp: 1, jf: 1, ex: 1, breach: 1, reminder: 2})
	assertReminded(t, id, date, ex, breach)

	putItem(t, map[string]ddbtypes.AttributeValue{
		"PK":          &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(id)},
		"SK":          &ddbtypes.AttributeValueMemberS{Value: types.RerunRequestSK(cronScheduleID, date)},
		"reason":      &ddbtypes.AttributeValueMemberS{Value: "manual"},
		"requestedAt": &ddbtypes.AttributeValueMemberS{Value: mockNow(t).UTC().Format(time.RFC3339)},
	})
	reportJob(t, id, date, waitLaunch(t, id, 2), types.JobEventSuccess)
	waitCompleted(t, id, date)
	watchdogAt(t, at(8, 20, 30))
	for _, typ := range []string{breach, ex} {
		if row := problemRow(t, id, date, typ); row != nil {
			t.Fatalf("%s problem row = %v after the rerun succeeded, want it deleted", typ, row)
		}
	}
}

// assertReminded fails unless the problem types of the pipeline's
// ALERT_REMINDER events for date, in sorted order, are want. Reminders sent in
// one pass can share a millisecond, so their order is not asserted.
func assertReminded(t *testing.T, pipeline, date string, want ...string) {
	t.Helper()
	var got []string
	for _, e := range ofDate(events(t, pipeline), date, eventDate) {
		if e.Type == string(types.EventAlertReminder) {
			got = append(got, fmt.Sprint(e.Detail["problemType"]))
		}
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("%s reminders for %s are of %v, want %v", pipeline, date, got, want)
	}
}
