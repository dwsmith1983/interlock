//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A run whose execution is stopped leaves its trigger row RUNNING on the live
// index. Once the clock passes the row's staleAt (the lock time plus
// SFN_TIMEOUT_SECONDS, 4h, and 30 minutes), the watchdog finds the row with
// its index Query, publishes SFN_TIMEOUT and sets it FAILED_FINAL.
func TestScenarioStaleTrigger(t *testing.T) {
	const id = "stale-trigger"
	start, date := startDay(t)
	putConfig(t, scenarioConfig(id))

	writeReady(t, id, date)
	runID := waitLaunch(t, id, 1)
	jt, vp := string(types.EventJobTriggered), string(types.EventValidationPassed)
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1})
	ctx, cancel := callCtx()
	defer cancel()
	if _, err := sfnAPI.StopExecution(ctx, &sfn.StopExecutionInput{ExecutionArn: aws.String(executionARN(runID))}); err != nil {
		t.Fatalf("stop execution %s: %v", runID, err)
	}
	assertTriggerStatus(t, id, date, types.TriggerStatusRunning)

	advanceTo(t, start.Add(4*time.Hour+35*time.Minute))
	invokeWatchdog(t)
	timeout := string(types.EventSFNTimeout)
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, timeout: 1}, []string{jt, timeout})
	assertTriggerStatus(t, id, date, types.TriggerStatusFailedFinal)
	assertLaunches(t, id, 1)
}
