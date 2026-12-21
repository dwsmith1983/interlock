//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A pipeline switched to dry run while its job runs keeps that run real. The
// clock moves past the Lambdas' 5 minute config cache, so every later step
// reads dryRun: the job's failure publishes and alerts JOB_FAILED, and the
// failure retry launches the job again and completes the date.
func TestScenarioStartedRunStaysReal(t *testing.T) {
	const id = "started-stays-real"
	start, date := startDay(t)
	cfg := scenarioConfig(id)
	cfg.Job.MaxRetries = 1
	putConfig(t, cfg)

	writeReady(t, id, date)
	runA := waitLaunch(t, id, 1)
	cfg.DryRun = true
	putConfig(t, cfg)
	advanceTo(t, start.Add(10*time.Minute))

	reportJob(t, id, date, runA, types.JobEventFail)
	runB := waitLaunch(t, id, 2)
	if want := runA + "-r1"; runB != want {
		t.Fatalf("retry run ID = %q, want %q", runB, want)
	}
	reportJob(t, id, date, runB, types.JobEventSuccess)
	waitCompleted(t, id, date)

	jt, vp := string(types.EventJobTriggered), string(types.EventValidationPassed)
	jf, jc := string(types.EventJobFailed), string(types.EventJobCompleted)
	waitEvents(t, id, date, map[string]int{jt: 3, vp: 2, jf: 1, jc: 1}, []string{vp, jf, jc})
	waitAlerts(t, id, alert{id, date, jf}, alert{id, date, jc})
	assertLaunches(t, id, 2)
}
