//go:build e2e

package e2e

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A validation rule sensor counts only for the run its date names. A dateless
// write of the "upstream" rule sensor publishes one SENSOR_INVALID with role
// rule. The sensor is then dated the day before, so the run for date starts
// (the stream's JOB_TRIGGERED) but its evaluations fail: no VALIDATION_PASSED
// and no launch after three readiness checks. Writing "upstream" for date then
// passes the next evaluation, and the job launches and completes. The
// evaluation window is 10 minutes of real time, far longer than the scenario
// needs, so a slow runner does not close it first.
func TestScenarioRuleSensorOtherDate(t *testing.T) {
	const id = "rule-sensor-other-date"
	start, date := startDay(t)
	yesterday := start.AddDate(0, 0, -1).Format(smokeDateLayout)
	cfg := scenarioConfig(id)
	cfg.Schedule.Evaluation = types.EvaluationWindow{Window: "600s", Interval: "5s"}
	cfg.Validation.Rules = append(cfg.Validation.Rules, types.ValidationRule{Key: "upstream", Check: types.CheckExists})
	putConfig(t, cfg)
	invalid, jt, vp, jc := string(types.EventSensorInvalid), string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)

	writeSensor(t, id, "upstream", map[string]interface{}{"status": "ok"})
	waitEvents(t, id, date, map[string]int{invalid: 1})
	assertDetails(t, id, date, invalid, map[string]any{"sensorKey": "upstream", "role": "rule", "reason": "the row has no date field"})
	assertControlRow(t, id, "SENSOR_INVALID#upstream#missing-date")

	writeSensor(t, id, "upstream", map[string]interface{}{"status": "ok", "date": yesterday})
	writeReady(t, id, date)
	var exec string
	waitFor(t, settleTimeout, id+" three readiness checks", func() bool {
		if names := executionNames(t, id+"-"); len(names) == 1 {
			exec = names[0]
		}
		return exec != "" && stateExits(executionHistory(t, exec), "IsReady") >= 3
	})
	waitEvents(t, id, date, map[string]int{invalid: 1, jt: 1})
	assertLaunches(t, id, 0)

	writeSensor(t, id, "upstream", map[string]interface{}{"status": "ok", "date": date})
	reportJob(t, id, date, waitLaunch(t, id, 1), types.JobEventSuccess)
	waitCompleted(t, id, date)
	waitEvents(t, id, date, map[string]int{invalid: 1, jt: 2, vp: 1, jc: 1})
	assertLaunches(t, id, 1)
	if names := executionNames(t, id+"-"); len(names) != 1 {
		t.Fatalf("%s executions = %v, want one", id, names)
	}
}

// stateExits counts the times the execution history h left state.
func stateExits(h []sfntypes.HistoryEvent, state string) int {
	n := 0
	for _, e := range h {
		if d := e.StateExitedEventDetails; d != nil && aws.ToString(d.Name) == state {
			n++
		}
	}
	return n
}
