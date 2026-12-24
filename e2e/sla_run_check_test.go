//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// An SLA alert checks its run when it fires. Four pipelines share the 08:00
// deadline and have a RUN# row, so the 06:00 watchdog pass creates a warning
// and a breach schedule for each, and at 07:00 every warning goes out. Then
// one loses its RUN# row, one is switched to dry run before it starts, and one
// starts its job and is switched to dry run while the job runs. At 08:00 all
// four breach schedules fire. The run in progress is a real run, so only its
// breach and the untouched pipeline's publish.
func TestScenarioSLAAlertChecksRun(t *testing.T) {
	const keptID, droppedID, dryID, startedID = "sla-run-kept", "sla-run-dropped", "sla-run-dry", "sla-run-started"
	ids := []string{droppedID, dryID, startedID, keptID} // the ones that alert fire last
	start, date := startDay(t)
	at := func(hour int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, 0, 0, 0, time.UTC)
	}
	config := func(id string) types.PipelineConfig {
		cfg := scenarioConfig(id)
		cfg.SLA = &types.SLAConfig{Deadline: slaDeadline, ExpectedDuration: slaExpected}
		return cfg
	}
	for _, id := range ids {
		putConfig(t, config(id))
		putRunDate(t, id, date)
	}
	fireAll := func(hour, wantScanned int) {
		t.Helper()
		advanceTo(t, at(hour))
		for _, id := range ids {
			if scanned, fired := fireDueSchedules(t, id); scanned != wantScanned || fired != 1 {
				t.Fatalf("%s at %02d:00: schedules scanned=%d fired=%d, want %d and 1", id, hour, scanned, fired, wantScanned)
			}
		}
	}
	warn, breach := string(types.EventSLAWarning), string(types.EventSLABreach)

	invokeWatchdog(t)
	fireAll(7, 2)
	for _, id := range ids {
		waitEvents(t, id, date, map[string]int{warn: 1})
	}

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
	jt, vp := string(types.EventJobTriggered), string(types.EventValidationPassed)
	waitEvents(t, startedID, date, map[string]int{warn: 1, jt: 2, vp: 1})
	for _, id := range []string{dryID, startedID} {
		dry := config(id)
		dry.DryRun = true
		putConfig(t, dry)
	}
	fireAll(8, 1)

	assertTriggerStatus(t, startedID, date, types.TriggerStatusRunning)
	waitEvents(t, startedID, date, map[string]int{warn: 1, jt: 2, vp: 1, breach: 1}, []string{warn, breach})
	assertDetails(t, startedID, date, breach, slaDetail("schedule", types.TriggerStatusRunning, at(8)))
	waitAlerts(t, startedID, date, alert{startedID, date, warn}, alert{startedID, date, breach})
	waitEvents(t, keptID, date, map[string]int{warn: 1, breach: 1}, []string{warn, breach})
	waitAlerts(t, keptID, date, alert{keptID, date, warn}, alert{keptID, date, breach})
	for _, id := range []string{droppedID, dryID} {
		waitEvents(t, id, date, map[string]int{warn: 1})
		waitAlerts(t, id, date, alert{id, date, warn})
	}
}
