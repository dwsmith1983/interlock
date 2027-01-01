//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A relative SLA (maxDuration 2h, expectedDuration 30m) counts from the first
// sensor arrival near 10:00. A second rule never passes, so the job never
// starts: each evaluation runs out of its 10 s (real) window and is released
// before the 14:00 cutoff, leaving no trigger row, and each watchdog pass
// starts evaluation again. A run left RUNNING would keep the trigger lock, so
// the JOB_TRIGGERED and EVALUATION_RELEASED counts would stop growing. The
// watchdog publishes RELATIVE_SLA_WARNING once from 11:30 and
// RELATIVE_SLA_BREACH once from 12:00.
func TestScenarioRelativeSLAWarning(t *testing.T) {
	const id = "relative-sla"
	start, date := startDay(t)
	at := func(hour, minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, minute, 0, 0, time.UTC)
	}
	cfg := scenarioConfig(id)
	cfg.Schedule.Trigger.Cutoff = "14:00"
	cfg.Schedule.Evaluation = types.EvaluationWindow{Window: "10s", Interval: "5s"} // real seconds
	cfg.Validation.Rules = append(cfg.Validation.Rules, types.ValidationRule{Key: "upstream", Check: types.CheckExists})
	cfg.SLA = &types.SLAConfig{MaxDuration: "2h", ExpectedDuration: "30m"}
	putConfig(t, cfg)
	jt, released := string(types.EventJobTriggered), string(types.EventEvaluationReleased)
	warning, breach := string(types.EventRelativeSLAWarning), string(types.EventRelativeSLABreach)

	advanceTo(t, at(10, 0))
	writeReady(t, id, date)
	waitEvents(t, id, date, map[string]int{jt: 1, released: 1})

	// Each pass also restarts the released evaluation; wait for it to be
	// released again before the clock moves.
	advanceTo(t, at(11, 31))
	invokeWatchdog(t)
	waitEvents(t, id, date, map[string]int{jt: 2, released: 2, warning: 1})

	advanceTo(t, at(11, 40))
	invokeWatchdog(t)
	waitEvents(t, id, date, map[string]int{jt: 3, released: 3, warning: 1})

	advanceTo(t, at(12, 1))
	invokeWatchdog(t)
	waitEvents(t, id, date, map[string]int{jt: 4, released: 4, warning: 1, breach: 1})

	// The 12:01 pass restarts the evaluation before its SLA check, so the row is RUNNING.
	assertDetails(t, id, date, breach, map[string]any{"status": types.TriggerStatusRunning, "source": "watchdog",
		"actionHint": "no run of this date succeeded by the relative breach time"})
	waitAlerts(t, id, date, alert{id, date, warning}, alert{id, date, breach})
	assertLaunches(t, id, 0)
}

// A relative SLA (maxDuration 2h, expectedDuration 30m) counts from the first
// sensor arrival at 10:00. The job fails with no retry left, so the date is
// FAILED_FINAL long before the 12:00 breach. The watchdog passes at 11:31,
// 12:01 and 12:10 publish RELATIVE_SLA_WARNING and RELATIVE_SLA_BREACH once
// each, carrying the row's status.
func TestScenarioRelativeSLAFailedDate(t *testing.T) {
	const id = "relative-sla-failed"
	start, date := startDay(t)
	cfg := scenarioConfig(id)
	cfg.SLA = &types.SLAConfig{MaxDuration: "2h", ExpectedDuration: "30m"}
	putConfig(t, cfg)

	advanceTo(t, time.Date(start.Year(), start.Month(), start.Day(), 10, 0, 0, 0, time.UTC))
	writeReady(t, id, date)
	reportJob(t, id, date, waitLaunch(t, id, 1), types.JobEventFail)
	waitFor(t, settleTimeout, id+" trigger row FAILED_FINAL", func() bool {
		return triggerStatus(t, id, date) == types.TriggerStatusFailedFinal
	})
	for _, minute := range []int{91, 121, 130} {
		advanceTo(t, time.Date(start.Year(), start.Month(), start.Day(), 10, minute, 0, 0, time.UTC))
		invokeWatchdog(t)
	}

	warning, breach := string(types.EventRelativeSLAWarning), string(types.EventRelativeSLABreach)
	waitEvents(t, id, date, map[string]int{string(types.EventJobTriggered): 2, string(types.EventValidationPassed): 1,
		string(types.EventJobFailed): 1, string(types.EventRetryExhausted): 1, warning: 1, breach: 1}, []string{warning, breach})
	assertDetails(t, id, date, breach, map[string]any{"status": types.TriggerStatusFailedFinal, "source": "watchdog"})
}

// Each SLA kind alerts on its own. A pipeline has a 10:00 deadline and a 2h
// relative SLA, both with expectedDuration 30m, and its first sensor arrives
// a few seconds after 06:00. The job starts and keeps running, so the 07:31
// and 08:01 passes send RELATIVE_SLA_WARNING and RELATIVE_SLA_BREACH, and the
// 09:30 and 10:00 passes SLA_WARNING and SLA_BREACH.
func TestScenarioBothSLAKinds(t *testing.T) {
	const id = "sla-both-kinds"
	start, date := startDay(t)
	at := func(hour, minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, minute, 0, 0, time.UTC)
	}
	cfg := scenarioConfig(id)
	cfg.SLA = &types.SLAConfig{Deadline: "10:00", MaxDuration: "2h", ExpectedDuration: "30m"}
	putConfig(t, cfg)
	invokeWatchdog(t)
	writeReady(t, id, date)
	runID := waitLaunch(t, id, 1)
	t.Cleanup(func() {
		ctx, cancel := callCtx()
		defer cancel()
		if _, err := sfnAPI.StopExecution(ctx, &sfn.StopExecutionInput{ExecutionArn: aws.String(executionARN(runID))}); err != nil {
			t.Errorf("stop execution %s: %v", runID, err)
		}
	})
	for _, clock := range []time.Time{at(7, 31), at(8, 1), at(9, 30), at(10, 0)} {
		watchdogAt(t, clock)
	}

	rw, rb := string(types.EventRelativeSLAWarning), string(types.EventRelativeSLABreach)
	warn, breach := string(types.EventSLAWarning), string(types.EventSLABreach)
	waitEvents(t, id, date, map[string]int{string(types.EventJobTriggered): 2, string(types.EventValidationPassed): 1,
		rw: 1, rb: 1, warn: 1, breach: 1}, []string{rw, rb, warn, breach})
	for _, typ := range []string{rw, rb, warn, breach} {
		assertDetails(t, id, date, typ, map[string]any{"status": types.TriggerStatusRunning, "source": "watchdog"})
	}
	waitAlerts(t, id, date, alert{id, date, rw}, alert{id, date, rb}, alert{id, date, warn}, alert{id, date, breach})
}

// A dry-run pipeline with a relative SLA (maxDuration 2h, expectedDuration
// 30m) records the first sensor arrival when the trigger condition first
// matches, as the live path does but in its own dry-run-first-sensor-arrival
// row, never the live first-sensor-arrival one, and projects the trigger time plus 30m
// against that arrival plus 2h. When the rules pass on the first write the
// arrival is the trigger time: met with 90m margin. When a second rule's
// sensor ("upstream") is written only 3h later, the rules pass on the next
// trigger write and the breach (arrival plus 2h) is already past: breach by
// about 90m. The dry run starts nothing.
func TestScenarioDryRunRelativeSLA(t *testing.T) {
	start, date := startDay(t)
	would, proj, done := string(types.EventDryRunWouldTrigger), string(types.EventDryRunSLAProjection), string(types.EventDryRunCompleted)
	for _, tc := range []struct {
		id         string
		rulesLater bool
		status     string
	}{
		{"dry-run-relative", false, "met"},
		{"dry-run-relative-late-rules", true, "breach"},
	} {
		t.Run(tc.id, func(t *testing.T) {
			cfg := scenarioConfig(tc.id)
			cfg.DryRun = true
			cfg.SLA = &types.SLAConfig{MaxDuration: "2h", ExpectedDuration: "30m"}
			if tc.rulesLater {
				cfg.Validation.Rules = append(cfg.Validation.Rules, types.ValidationRule{Key: "upstream", Check: types.CheckExists})
			}
			putConfig(t, cfg)

			writeReady(t, tc.id, date)
			if tc.rulesLater {
				waitFor(t, deliverTimeout, tc.id+" first sensor arrival", func() bool { return arrivalAt(t, tc.id, dryRunArrival+date) != "" })
				advanceTo(t, start.Add(3*time.Hour))
				writeSensor(t, tc.id, "upstream", map[string]interface{}{"status": "ready", "date": date})
				// A changed item, so the stream carries the second write.
				writeSensor(t, tc.id, scenarioSensor, map[string]interface{}{"status": "ready", "date": date, "attempt": 2})
			}
			waitEvents(t, tc.id, date, map[string]int{would: 1, proj: 1, done: 1})

			details := map[string]map[string]any{}
			for _, e := range ofDate(events(t, tc.id), date, eventDate) {
				details[e.Type] = e.Detail
			}
			triggered, _ := details[proj]["triggeredAt"].(string)
			triggeredAt, err := time.Parse(time.RFC3339, triggered)
			if err != nil {
				t.Fatalf("parse %s triggeredAt %q: %v", proj, triggered, err)
			}
			arrival := arrivalAt(t, tc.id, dryRunArrival+date)
			if live := arrivalAt(t, tc.id, "first-sensor-arrival#"+date); live != "" {
				t.Errorf("live first-sensor-arrival = %q, want none", live)
			}
			if !tc.rulesLater && arrival != triggered {
				t.Errorf("first sensor arrival = %q, want the trigger time %q", arrival, triggered)
			}
			arrivedAt, err := time.Parse(time.RFC3339, arrival)
			if err != nil {
				t.Fatalf("parse arrival %q: %v", arrival, err)
			}
			breachAt := arrivedAt.Add(2 * time.Hour).Format(time.RFC3339)
			wantMargin := arrivedAt.Add(2 * time.Hour).Sub(triggeredAt.Add(30 * time.Minute)).Seconds()
			if got := details[proj]["marginSeconds"]; got != wantMargin {
				t.Errorf("%s marginSeconds = %v, want %v", proj, got, wantMargin)
			}
			for key, want := range map[string]string{"status": tc.status, "deadline": breachAt, "sensorArrivalAt": arrival, "maxDuration": "2h"} {
				if got := details[proj][key]; got != want {
					t.Errorf("%s %s = %v, want %s", proj, key, got, want)
				}
			}
			if got := details[done]["slaStatus"]; got != tc.status {
				t.Errorf("%s slaStatus = %v, want %s", done, got, tc.status)
			}
			if got := details[done]["deadline"]; got != breachAt {
				t.Errorf("%s deadline = %v, want %s", done, got, breachAt)
			}

			waitAlerts(t, tc.id, date, alert{tc.id, date, would}, alert{tc.id, date, proj}, alert{tc.id, date, done})
			assertLaunches(t, tc.id, 0)
			assertTriggerStatus(t, tc.id, date, "")
		})
	}
}

// dryRunArrival prefixes the row a dry run records a date's first sensor
// arrival in.
const dryRunArrival = "dry-run-first-sensor-arrival#"

// arrivalAt is the arrivedAt of the pipeline's sensor row key, "" when there
// is none.
func arrivalAt(t *testing.T, pipeline, key string) string {
	t.Helper()
	ctx, cancel := callCtx()
	defer cancel()
	out, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(controlTable),
		ConsistentRead: aws.Bool(true),
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipeline)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.SensorSK(key)},
		},
	})
	if err != nil {
		t.Fatalf("get %s for %s: %v", key, pipeline, err)
	}
	data, _ := out.Item["data"].(*ddbtypes.AttributeValueMemberM)
	if data == nil {
		return ""
	}
	at, _ := data.Value["arrivedAt"].(*ddbtypes.AttributeValueMemberS)
	if at == nil {
		return ""
	}
	return at.Value
}
