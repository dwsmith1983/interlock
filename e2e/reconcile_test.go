//go:build e2e

package e2e

import (
	"testing"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A pipeline whose cutoff falls 7 days after its date (cutoffDayOffset 7)
// has its evaluation run out on the day, which releases the date with no
// trigger row. Nine days later, more than 8 days after the date but less
// than 8 days after its cutoff, the watchdog's reconciler still reads the
// date and closes it with one SENSOR_DEADLINE_EXPIRED (source
// reconciliation). The date has no RUN# row, so no other check closes it.
func TestScenarioLongCutoffReconciled(t *testing.T) {
	const id = "long-cutoff"
	start, date := startDay(t)
	cfg := scenarioConfig(id)
	cfg.Schedule.Trigger.Cutoff, cfg.Schedule.Trigger.CutoffDayOffset = "23:59", 7
	cfg.Schedule.Evaluation = types.EvaluationWindow{Window: "10s", Interval: "5s"} // real seconds
	cfg.Validation.Rules = append(cfg.Validation.Rules, types.ValidationRule{Key: "upstream", Check: types.CheckExists})
	putConfig(t, cfg)

	writeReady(t, id, date)
	jt, released := string(types.EventJobTriggered), string(types.EventEvaluationReleased)
	waitEvents(t, id, date, map[string]int{jt: 1, released: 1})
	assertReleased(t, id, date, 1)

	advanceTo(t, start.AddDate(0, 0, 9))
	invokeWatchdog(t)
	expired := string(types.EventSensorDeadlineExpired)
	waitEvents(t, id, date, map[string]int{jt: 1, released: 1, expired: 1})
	assertDetails(t, id, date, expired, map[string]any{"source": "reconciliation"})
	assertTriggerStatus(t, id, date, types.TriggerStatusFailedFinal)
	assertLaunches(t, id, 0)
}
