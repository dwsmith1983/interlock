//go:build e2e

package e2e

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A started run keeps the SLA its RUN# row holds. Two pipelines with a 16:00
// deadline get their rows at 06:00 (warning 15:00, breach 16:00) and start.
// Then one config moves the deadline to 18:00 and the other drops sla. The
// 08:59 pass is more than 6 hours before the row's warning and schedules
// nothing, the 09:00 pass creates both at the row's times, which the moved
// deadline would not have done before 11:00. Both alerts fire at those times
// with the row's breachAt and the config's deadline text, none without sla.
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

	advanceTo(t, at(8, 59)) // past the watchdog's 5 minute config cache
	invokeWatchdog(t)
	for _, id := range []string{movedID, removedID} {
		if _, scanned := dueSchedules(t, id, at(23, 0)); scanned != 0 {
			t.Fatalf("%s at 08:59: %d schedules, want none", id, scanned)
		}
	}
	advanceTo(t, at(9, 0))
	invokeWatchdog(t)
	breachAt := at(16, 0).Format(time.RFC3339)
	for id, deadline := range map[string]string{movedID: "18:00", removedID: ""} {
		due, _ := dueSchedules(t, id, at(23, 0))
		if len(due) != 2 || !due[0].at.Equal(at(15, 0)) || !due[1].at.Equal(at(16, 0)) {
			t.Fatalf("%s schedules = %+v, want the warning at 15:00 and the breach at 16:00", id, due)
		}
		for _, s := range due {
			var in struct{ Deadline, BreachAt string }
			if err := json.Unmarshal([]byte(s.Input), &in); err != nil || in.Deadline != deadline || in.BreachAt != breachAt {
				t.Fatalf("%s schedule %s input = %s (%v), want deadline %q and breachAt %s", id, s.Name, s.Input, err, deadline, breachAt)
			}
		}
	}

	warn, breach := string(types.EventSLAWarning), string(types.EventSLABreach)
	for _, hour := range []int{15, 16} {
		advanceTo(t, at(hour, 0))
		for _, id := range []string{movedID, removedID} {
			if _, fired := fireDueSchedules(t, id); fired != 1 {
				t.Fatalf("%s at %02d:00: fired %d schedules, want 1", id, hour, fired)
			}
		}
	}
	jt, vp := string(types.EventJobTriggered), string(types.EventValidationPassed)
	for id, deadline := range map[string]any{movedID: "18:00", removedID: nil} {
		waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, warn: 1, breach: 1}, []string{warn, breach})
		assertDetails(t, id, date, breach, map[string]any{"status": types.TriggerStatusRunning, "breachAt": breachAt, "deadline": deadline})
		waitAlerts(t, id, date, alert{id, date, warn}, alert{id, date, breach})
	}
}

// The cancel verdict follows the run's RUN# row. A pipeline with a 16:00
// deadline gets its row at 06:00 (breach 16:00) and starts, then its config
// moves sla.deadlineDayOffset to 1 (and the cutoff a day later with it, so the
// config stays valid). The run completes at 17:00: by the input's
// deadline and the new offset the breach is 16:00 the next day and the run met
// it, while the row's breach has passed, and the verdict is SLA_BREACH with
// the row's breachAt.
func TestScenarioSLAVerdictFromRunRow(t *testing.T) {
	const id = "sla-row-verdict"
	start, date := startDay(t)
	breachAt := time.Date(start.Year(), start.Month(), start.Day(), 16, 0, 0, 0, time.UTC)
	cfg := scenarioConfig(id)
	cfg.SLA = &types.SLAConfig{Deadline: "16:00", ExpectedDuration: slaExpected}
	putConfig(t, cfg)
	invokeWatchdog(t)
	writeReady(t, id, date)
	runID := waitLaunch(t, id, 1)
	cfg.SLA.DeadlineDayOffset, cfg.Schedule.Trigger.CutoffDayOffset = 1, 1
	putConfig(t, cfg)

	advanceTo(t, breachAt.Add(time.Hour))
	reportJob(t, id, date, runID, types.JobEventSuccess)
	waitCompleted(t, id, date)
	waitExecutionDone(t, runID)
	jt, vp, jc, breach := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted), string(types.EventSLABreach)
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, jc: 1, breach: 1})
	assertDetails(t, id, date, breach, map[string]any{"source": "cancel", "status": types.TriggerStatusCompleted,
		"breachAt": breachAt.Format(time.RFC3339), "deadline": "16:00"})
}
