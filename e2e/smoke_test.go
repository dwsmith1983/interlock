//go:build e2e

package e2e

import (
	"slices"
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/pkg/types"
)

const (
	smokePipeline   = "smoke"
	smokeSensor     = "smoke-ready"
	smokeCutoff     = "10:00"         // latest start time, 10:00 UTC on each run date
	settleTimeout   = 3 * time.Minute // first run: includes Lambda cold starts
	deliverTimeout  = time.Minute     // EventBridge delivery after a known publish
	cronScheduleID  = "cron"          // lambda.ResolveScheduleID for smokeConfig and scenarioConfig
	smokeDateLayout = "2006-01-02"
)

// smokeConfig is a sensor-triggered pipeline whose http job is the mock,
// expected to start by its 10:00 cutoff. The start-by and the cutoff give the
// watchdog something to do on the next simulated day (whose RUN# row the
// first watchdog pass writes), which is how the test sees the advanced clock
// reach the Lambdas. Its
// schedule.period is current, as in scenarioConfig.
func smokeConfig() types.PipelineConfig {
	return types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: smokePipeline},
		Schedule: types.ScheduleConfig{
			Cron:   "0 10 * * *",
			Period: types.SchedulePeriodCurrent,
			Trigger: &types.TriggerCondition{
				Key: smokeSensor, Check: types.CheckEquals, Field: "status", Value: "ready",
				Cutoff: smokeCutoff,
			},
			Evaluation: types.EvaluationWindow{Window: "60s", Interval: "5s"},
		},
		Validation: types.ValidationConfig{
			Trigger: "ALL",
			Rules:   []types.ValidationRule{{Key: smokeSensor, Check: types.CheckExists}},
		},
		Job: types.JobConfig{
			Type:   types.TriggerHTTP,
			Config: map[string]interface{}{"method": "POST", "url": mockURLForLambdas + "/jobs/" + smokePipeline + "/run"},
		},
	}
}

func TestHarnessSmoke(t *testing.T) {
	// A fresh day at 06:00, before the 10:00 cutoff, whichever test ran
	// before: a sensor after the cutoff would start nothing.
	day, date := startDay(t)

	// The config goes in first: the stream-router's config cache is pinned
	// to the simulated clock, so it must see the config on its first load.
	putConfig(t, smokeConfig())
	invokeWatchdog(t) // writes the RUN# rows, the next day's among them
	writeSensor(t, smokePipeline, smokeSensor, map[string]interface{}{"status": "ready", "date": date})

	// The http job reports its own result under the run ID it was sent.
	reportJob(t, smokePipeline, date, waitLaunch(t, smokePipeline, 1), types.JobEventSuccess)
	waitFor(t, settleTimeout, "the trigger row to reach COMPLETED", func() bool {
		return triggerStatus(t, smokePipeline, date) == types.TriggerStatusCompleted
	})
	if n := len(launches(t, smokePipeline)); n != 1 {
		t.Fatalf("mock job launches = %d, want exactly 1", n)
	}

	var evs []event
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("last events read: %v", eventTypes(evs))
		}
	})
	vp, jc := string(types.EventValidationPassed), string(types.EventJobCompleted)
	waitFor(t, deliverTimeout, "exactly the first run's events", func() bool {
		evs = ofDate(events(t, smokePipeline), date, eventDate)
		return exactRunEvents(evs, vp, jc)
	})

	// Next simulated day, which has a RUN# row, past its start-by and cutoff.
	// No sensor arrives, so the watchdog publishes SCHEDULE_MISSED and closes
	// that date: a FAILED_FINAL row keyed on the simulated date and
	// SENSOR_DEADLINE_EXPIRED stamped with simulated time.
	next := time.Date(day.Year(), day.Month(), day.Day()+1, 12, 0, 0, 0, time.UTC)
	nextDate := next.Format(smokeDateLayout)
	advanceTo(t, next)
	invokeWatchdog(t)
	if got := triggerStatus(t, smokePipeline, nextDate); got != types.TriggerStatusFailedFinal {
		t.Fatalf("trigger status for %s after the watchdog = %q, want %q", nextDate, got, types.TriggerStatusFailedFinal)
	}
	missed, deadline := string(types.EventScheduleMissed), string(types.EventSensorDeadlineExpired)
	waitFor(t, deliverTimeout, "exactly SCHEDULE_MISSED and SENSOR_DEADLINE_EXPIRED for "+nextDate, func() bool {
		evs = ofDate(events(t, smokePipeline), nextDate, eventDate)
		return slices.Equal(eventTypes(evs), []string{missed, deadline})
	})
	// Between the advanced instant and the mock's now: a Lambda on the wall
	// clock (2026-11, after both) would fail the upper bound.
	expired, simNow := evs[len(evs)-1], mockNow(t)
	if expired.Type != string(types.EventSensorDeadlineExpired) || expired.Date != nextDate ||
		expired.At.Before(next) || expired.At.After(simNow) {
		t.Fatalf("last event = %+v, want %s for %s stamped in [%s, %s]", expired, types.EventSensorDeadlineExpired,
			nextDate, next.Format(time.RFC3339), simNow.Format(time.RFC3339))
	}
	if got := expired.Detail["cutoff"]; got != smokeCutoff {
		t.Fatalf("SENSOR_DEADLINE_EXPIRED detail.cutoff = %v, want %s (detail: %v)", got, smokeCutoff, expired.Detail)
	}
	// A later pass finds the FAILED_FINAL row and alerts nothing more; the
	// alerts drain below gives a second publish time to arrive.
	invokeWatchdog(t)

	// No SLA is configured, so nothing may have been scheduled.
	if scanned, fired := fireDueSchedules(t, smokePipeline); scanned != 0 || fired != 0 {
		t.Fatalf("schedules scanned=%d fired=%d, want 0 and 0 for a pipeline without an SLA", scanned, fired)
	}

	waitAlerts(t, smokePipeline, date, alert{smokePipeline, date, jc})
	waitAlerts(t, smokePipeline, nextDate, alert{smokePipeline, nextDate, missed}, alert{smokePipeline, nextDate, deadline})
	if evs = ofDate(events(t, smokePipeline), date, eventDate); !exactRunEvents(evs, vp, jc) {
		t.Fatalf("events for %s after the second watchdog pass = %v, want the first run's only", date, eventTypes(evs))
	}
	if evs = ofDate(events(t, smokePipeline), nextDate, eventDate); !slices.Equal(eventTypes(evs), []string{missed, deadline}) {
		t.Fatalf("events for %s after the second watchdog pass = %v, want one SENSOR_DEADLINE_EXPIRED", nextDate, eventTypes(evs))
	}
	if n := len(launches(t, smokePipeline)); n != 1 {
		t.Fatalf("mock job launches at the end = %d, want still 1", n)
	}
}

// exactRunEvents reports whether evs is exactly want in that order plus two
// JOB_TRIGGERED anywhere: the stream-router and the orchestrator both publish
// one, and the first races the first evaluate.
func exactRunEvents(evs []event, want ...string) bool {
	got := eventTypes(evs)
	return len(got) == len(want)+2 && countOf(got, string(types.EventJobTriggered)) == 2 && isSubsequence(want, got)
}

// isSubsequence reports whether want appears in got in order, gaps allowed.
func isSubsequence(want, got []string) bool {
	i := 0
	for _, g := range got {
		if i < len(want) && g == want[i] {
			i++
		}
	}
	return i == len(want)
}

func countOf(xs []string, x string) int {
	n := 0
	for _, v := range xs {
		if v == x {
			n++
		}
	}
	return n
}
