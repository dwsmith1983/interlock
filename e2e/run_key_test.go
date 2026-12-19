//go:build e2e

package e2e

import (
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/lambda"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestScenarioBadRunKey: pipeline A has a RUN# row for its date and one whose
// key is the date plus "x", inside the dates the watchdog reads; pipeline B
// is healthy. Both miss their 08:00 start-by. The 08:05 pass fails, naming
// the bad key, and publishes WATCHDOG_DEGRADED for the start-by check; B
// still gets its SCHEDULE_MISSED and A gets none. With the bad row deleted,
// the 08:10 pass succeeds and A gets its SCHEDULE_MISSED.
func TestScenarioBadRunKey(t *testing.T) {
	const bad, good = "bad-run-key", "bad-run-key-healthy"
	start, date := startDay(t)
	badKey := date + "x"
	for _, id := range []string{bad, good} {
		cfg := scenarioConfig(id)
		cfg.Schedule.Cron = "0 8 * * *"
		putConfig(t, cfg)
		putRunDate(t, id, date)
		t.Cleanup(func() { deleteControlRow(t, types.PipelinePK(id), types.RunSK(date)) })
	}
	putRunDate(t, bad, badKey)
	t.Cleanup(func() { deleteControlRow(t, types.PipelinePK(bad), types.RunSK(badKey)) })
	missed := string(types.EventScheduleMissed)
	passAt := func(minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), 8, minute, 0, 0, time.UTC)
	}

	advanceTo(t, passAt(5))
	if payload := invokeWatchdogFailing(t); !strings.Contains(payload, badKey) {
		t.Errorf("watchdog error = %s, want it to name %s", payload, badKey)
	}

	waitEvents(t, good, date, map[string]int{missed: 1})
	waitFor(t, deliverTimeout, "WATCHDOG_DEGRADED for the start-by check", func() bool {
		for _, e := range events(t, "") {
			if e.Type == string(types.EventWatchdogDegraded) && !e.At.Before(passAt(5)) && strings.Contains(e.Message, "missed-schedules") {
				return true
			}
		}
		return false
	})
	if evs := events(t, bad); len(evs) != 0 {
		t.Fatalf("%s events = %+v, want none while its bad row is there", bad, evs)
	}

	deleteControlRow(t, types.PipelinePK(bad), types.RunSK(badKey))
	advanceTo(t, passAt(10))
	invokeWatchdog(t)
	waitEvents(t, bad, date, map[string]int{missed: 1})
	if at := events(t, bad)[0].At; at.Before(passAt(10)) {
		t.Fatalf("%s %s at %s, want it from the 08:10 pass", bad, missed, at)
	}
}

// invokeWatchdogFailing runs one watchdog pass that must end in a function
// error, and returns the error payload.
func invokeWatchdogFailing(t *testing.T) string {
	t.Helper()
	ctx, cancel := callCtx()
	defer cancel()
	out, err := lambdaAPI.Invoke(ctx, &lambda.InvokeInput{FunctionName: aws.String(watchdogFn), Payload: []byte("{}")})
	if err != nil {
		t.Fatalf("invoke %s: %v", watchdogFn, err)
	}
	if out.FunctionError == nil {
		t.Fatalf("invoke %s succeeded, want a function error", watchdogFn)
	}
	return string(out.Payload)
}
