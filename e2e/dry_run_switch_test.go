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
	waitAlerts(t, id, date, alert{id, date, jf}, alert{id, date, jc})
	assertLaunches(t, id, 2)
}

// A run that completed live stays real after a switch to dry run: a post-run
// sensor that drifts from the baseline publishes POST_RUN_DRIFT, and the drift
// rerun launches the job and completes. The clock moves past the Lambdas' 5
// minute config cache first.
func TestScenarioCompletedRunStaysReal(t *testing.T) {
	const id, postRunSensor = "completed-stays-real", "row-count"
	start, date := startDay(t)
	cfg := scenarioConfig(id)
	cfg.PostRun = &types.PostRunConfig{
		Rules:      []types.ValidationRule{{Key: postRunSensor, Check: types.CheckExists}},
		DriftField: "count", WatchWindow: "2h",
	}
	putConfig(t, cfg)
	jt, vp, jc := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)
	drift, accepted, base := string(types.EventPostRunDrift), string(types.EventRerunAccepted), string(types.EventPostRunBaselineCaptured)
	run := func(n int, want map[string]int) {
		name := waitLaunch(t, id, n)
		reportJob(t, id, date, name, types.JobEventSuccess)
		waitEvents(t, id, date, want)
		waitCompleted(t, id, date)
		waitExecutionDone(t, name)
	}

	writeSensor(t, id, postRunSensor, map[string]interface{}{"count": 100, "date": date})
	writeReady(t, id, date)
	run(1, map[string]int{jt: 2, vp: 1, jc: 1, base: 1})
	cfg.DryRun = true
	putConfig(t, cfg)
	advanceTo(t, start.Add(20*time.Minute))

	writeSensor(t, id, postRunSensor, map[string]interface{}{"count": 120, "date": date})
	run(2, map[string]int{jt: 3, vp: 2, jc: 2, base: 2, drift: 1, accepted: 1})
	assertLaunches(t, id, 2)
	assertTriggerStatus(t, id, date, types.TriggerStatusCompleted)
	waitAlerts(t, id, date, alert{id, date, jc}, alert{id, date, jc}, alert{id, date, drift}, alert{id, date, accepted})
}
