//go:build e2e

package e2e

import (
	"strings"
	"testing"
	"time"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A critical cron pipeline (10m reminders), its RUN# row written by the 06:00
// pass, misses its 08:00 start-by: the 08:05
// pass publishes SCHEDULE_MISSED, the 08:15:30 pass one ALERT_REMINDER (Slack
// and the critical SNS topic, with the problem's key). A breaker row then makes
// the 08:20:30 pass publish REMINDERS_STOPPED and the 08:30:30 pass, with a
// reminder due, nothing. Deleting the row makes the 08:35:30 pass send the
// second reminder. Once the run started a pass deletes the problem row, and
// 08:45:30 sends nothing.
func TestScenarioReminders(t *testing.T) {
	const id = "reminder-critical"
	start, date := startDay(t)
	putMapping(t, types.Mapping{Pipelines: map[string]types.PipelineLevel{id: {Criticality: types.LevelCritical}},
		Levels: map[string]types.LevelConfig{types.LevelCritical: {Reminder: "10m"}}})
	t.Cleanup(func() { putMapping(t, types.Mapping{}) })
	cfg := scenarioConfig(id)
	cfg.Schedule.Cron = "0 8 * * *"
	putConfig(t, cfg)
	invokeWatchdog(t)
	missed, reminder, stopped := string(types.EventScheduleMissed), string(types.EventAlertReminder), string(types.EventRemindersStopped)
	pass := func(minute, second int) { // seconds give the ticking mock clock slack both ways
		t.Helper()
		advanceTo(t, time.Date(start.Year(), start.Month(), start.Day(), 8, minute, second, 0, time.UTC))
		invokeWatchdog(t)
	}

	pass(5, 0)
	waitEvents(t, id, date, map[string]int{missed: 1})
	pass(15, 30)
	waitEvents(t, id, date, map[string]int{missed: 1, reminder: 1}, []string{missed, reminder})
	assertDetails(t, id, date, reminder, map[string]any{"problemType": missed, "openFor": "10m", "reminder": float64(1)})

	pk, stopSK := types.PipelinePK(id), types.StopRemindersSK(date, missed)
	putItem(t, map[string]ddbtypes.AttributeValue{"PK": &ddbtypes.AttributeValueMemberS{Value: pk},
		"SK": &ddbtypes.AttributeValueMemberS{Value: stopSK}, "by": &ddbtypes.AttributeValueMemberS{Value: "jsmith"}})
	t.Cleanup(func() { deleteControlRow(t, pk, stopSK) })
	pass(20, 30)
	waitEvents(t, id, date, map[string]int{missed: 1, reminder: 1, stopped: 1}, []string{missed, reminder, stopped})
	assertDetails(t, id, date, stopped, map[string]any{"problemType": missed, "by": "jsmith"})
	pass(30, 30)
	waitEvents(t, id, date, map[string]int{missed: 1, reminder: 1, stopped: 1})
	deleteControlRow(t, pk, stopSK)
	pass(35, 30)
	waitEvents(t, id, date, map[string]int{missed: 1, reminder: 2, stopped: 1}, []string{missed, reminder, stopped, reminder})
	assertDetails(t, id, date, reminder, map[string]any{"reminder": float64(1)}, map[string]any{"openFor": "30m", "reminder": float64(2)})

	writeReady(t, id, date)
	runID := waitLaunch(t, id, 1)
	reportJobOn(t, "cron", id, date, runID, types.JobEventSuccess)
	waitFor(t, settleTimeout, id+" execution to succeed", func() bool {
		return executionStatus(t, runID) == sfntypes.ExecutionStatusSucceeded
	})
	invokeWatchdog(t)
	if row := problemRow(t, id, date, missed); row != nil {
		t.Fatalf("%s problem row = %v after the run started, want it deleted", missed, row)
	}
	pass(45, 30)
	jt, vp, jc := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)
	waitEvents(t, id, date, map[string]int{missed: 1, reminder: 2, stopped: 1, jt: 2, vp: 1, jc: 1})
	waitAlerts(t, id, date, alert{id, date, missed}, alert{id, date, reminder}, alert{id, date, stopped}, alert{id, date, reminder}, alert{id, date, jc})
	missedSummary := snsSummary(types.LevelCritical, id, missed, date)
	note := func(n string) string { return strings.Replace(missedSummary, " key=", " ("+n+") key=", 1) }
	waitSNS(t, types.LevelCritical, id, date, missedSummary, note("open 10m, reminder 1"), note("reminders stopped by jsmith"), note("open 30m, reminder 2"))
}
