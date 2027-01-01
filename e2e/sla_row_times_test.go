//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A started run keeps the SLA its RUN# row holds. Two pipelines with a 16:00
// deadline get their rows at 06:00 (warning 15:00, breach 16:00) and start at
// 12:00. Then one config moves the deadline to 18:00 and the other drops sla.
// The 15:00 and 16:00 watchdog passes send the warning and the breach at the
// row's times, with the row's breachAt and the config's deadline text, none
// without sla.
func TestScenarioSLAFromRunRow(t *testing.T) {
	const movedID, removedID = "sla-row-moved", "sla-row-removed"
	start, date := startDay(t)
	at := func(hour, minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, minute, 0, 0, time.UTC)
	}
	config := func(id, deadline string) types.PipelineConfig {
		cfg := scenarioConfig(id)
		cfg.SLA = &types.SLAConfig{Deadline: deadline, ExpectedDuration: slaExpected}
		return cfg
	}
	for _, id := range []string{movedID, removedID} {
		putConfig(t, config(id, "16:00"))
	}
	invokeWatchdog(t)
	advanceTo(t, at(12, 0)) // so the runs are not stale by 16:00
	for _, id := range []string{movedID, removedID} {
		writeReady(t, id, date)
		runID := waitLaunch(t, id, 1)
		t.Cleanup(func() {
			ctx, cancel := callCtx()
			defer cancel()
			if _, err := sfnAPI.StopExecution(ctx, &sfn.StopExecutionInput{ExecutionArn: aws.String(executionARN(runID))}); err != nil {
				t.Errorf("stop execution %s: %v", runID, err)
			}
		})
	}
	putConfig(t, config(movedID, "18:00"))
	putConfig(t, scenarioConfig(removedID))

	breachAt := at(16, 0).Format(time.RFC3339)
	warn, breach := string(types.EventSLAWarning), string(types.EventSLABreach)
	for _, hour := range []int{15, 16} {
		watchdogAt(t, at(hour, 0)) // the first is past the watchdog's 5 minute config cache
	}
	jt, vp := string(types.EventJobTriggered), string(types.EventValidationPassed)
	for id, deadline := range map[string]any{movedID: "18:00", removedID: nil} {
		waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, warn: 1, breach: 1}, []string{warn, breach})
		assertDetails(t, id, date, breach, map[string]any{"status": types.TriggerStatusRunning, "source": "watchdog", "breachAt": breachAt, "deadline": deadline})
		waitAlerts(t, id, date, alert{id, date, warn}, alert{id, date, breach})
	}
}

// The cancel verdict follows the run's RUN# row. A pipeline with a 16:00
// deadline gets its row at 06:00 (breach 16:00) and starts at 13:00, then its config
// moves sla.deadlineDayOffset to 1 (and the cutoff a day later with it, so the
// config stays valid). The 16:30 watchdog pass sends SLA_BREACH at the row's
// breach. The run completes at 17:00: by the input's deadline and the new
// offset the breach is 16:00 the next day and the run met it, while the row's
// breach has passed, so the cancel step records the SLA_BREACH verdict and
// publishes no second SLA_BREACH.
func TestScenarioSLAVerdictFromRunRow(t *testing.T) {
	const id = "sla-row-verdict"
	start, date := startDay(t)
	breachAt := time.Date(start.Year(), start.Month(), start.Day(), 16, 0, 0, 0, time.UTC)
	cfg := scenarioConfig(id)
	cfg.SLA = &types.SLAConfig{Deadline: "16:00", ExpectedDuration: slaExpected}
	putConfig(t, cfg)
	invokeWatchdog(t)
	advanceTo(t, breachAt.Add(-3*time.Hour)) // so the run is not stale by 16:30
	writeReady(t, id, date)
	runID := waitLaunch(t, id, 1)
	cfg.SLA.DeadlineDayOffset, cfg.Schedule.Trigger.CutoffDayOffset = 1, 1
	putConfig(t, cfg)

	watchdogAt(t, breachAt.Add(30*time.Minute))
	advanceTo(t, breachAt.Add(time.Hour))
	reportJob(t, id, date, runID, types.JobEventSuccess)
	waitCompleted(t, id, date)
	waitExecutionDone(t, runID)
	jt, vp, jc, breach := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted), string(types.EventSLABreach)
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, jc: 1, breach: 1})
	assertDetails(t, id, date, breach, map[string]any{"source": "watchdog", "status": types.TriggerStatusRunning,
		"breachAt": breachAt.Format(time.RFC3339), "deadline": "16:00"})
	if got := triggerAttr(t, id, date, "slaVerdict"); got != breach {
		t.Fatalf("%s slaVerdict for %s = %q, want %s", id, date, got, breach)
	}
}

// A run keeps its SLA after sla is removed from the config. A pipeline with a
// 16:00 deadline gets its row at 06:00 (warning 15:00, breach 16:00), and run
// 1 fails at 06:00, before the breach, with no verdict. Then sla is removed
// and a manual RERUN_REQUEST starts run 2, whose execution input has no sla.
// Run 2 completes, and its cancel step, with empty sla fields, publishes
// SLA_MET with the row's breachAt and no deadline text.
func TestScenarioSLAVerdictAfterSLARemoved(t *testing.T) {
	const id = "sla-row-removed-rerun"
	start, date := startDay(t)
	at := func(hour int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, 0, 0, 0, time.UTC)
	}
	cfg := scenarioConfig(id)
	cfg.SLA = &types.SLAConfig{Deadline: "16:00", ExpectedDuration: slaExpected}
	putConfig(t, cfg)
	invokeWatchdog(t)
	writeReady(t, id, date)
	run1 := waitLaunch(t, id, 1)
	reportJob(t, id, date, run1, types.JobEventFail)
	waitExecutionDone(t, run1)
	assertTriggerStatus(t, id, date, types.TriggerStatusFailedFinal)
	jt, vp, jf, ex := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobFailed), string(types.EventRetryExhausted)
	accepted, jc, met := string(types.EventRerunAccepted), string(types.EventJobCompleted), string(types.EventSLAMet)
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, jf: 1, ex: 1})

	putConfig(t, scenarioConfig(id))
	advanceTo(t, at(9)) // past the config caches
	putItem(t, map[string]ddbtypes.AttributeValue{
		"PK":          &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(id)},
		"SK":          &ddbtypes.AttributeValueMemberS{Value: types.RerunRequestSK(cronScheduleID, date)},
		"reason":      &ddbtypes.AttributeValueMemberS{Value: "manual"},
		"requestedAt": &ddbtypes.AttributeValueMemberS{Value: mockNow(t).UTC().Format(time.RFC3339)},
	})
	run2 := waitLaunch(t, id, 2)
	reportJob(t, id, date, run2, types.JobEventSuccess)
	waitCompleted(t, id, date)
	waitExecutionDone(t, run2)
	if !stateExited(executionHistory(t, run2), "CancelSLASchedules") {
		t.Fatalf("execution %s did not run CancelSLASchedules", run2)
	}
	waitEvents(t, id, date, map[string]int{jt: 3, vp: 2, jf: 1, ex: 1, accepted: 1, jc: 1, met: 1})
	assertDetails(t, id, date, met, map[string]any{"source": "cancel", "status": types.TriggerStatusCompleted,
		"breachAt": at(16).Format(time.RFC3339), "deadline": nil})
	if got := triggerAttr(t, id, date, "slaVerdict"); got != met {
		t.Fatalf("%s slaVerdict for %s = %q, want %s", id, date, got, met)
	}
}
