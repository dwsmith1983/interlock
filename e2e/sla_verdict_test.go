//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// triggerAttr is the string attribute attr on the pipeline's trigger row for
// date, "" when the row or the attribute is missing.
func triggerAttr(t *testing.T, pipeline, date, attr string) string {
	t.Helper()
	ctx, cancel := callCtx()
	defer cancel()
	sk := types.TriggerSK(cronScheduleID, date)
	out, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(controlTable),
		ConsistentRead: aws.Bool(true),
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipeline)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: sk},
		},
	})
	if err != nil {
		t.Fatalf("get %s for %s: %v", sk, pipeline, err)
	}
	v, _ := out.Item[attr].(*ddbtypes.AttributeValueMemberS)
	if v == nil {
		return ""
	}
	return v.Value
}

// A date is judged by its first run only. With the deadline at 08:00 and a
// 4h watch window, the 06:00 watchdog pass writes its RUN# row, warning and
// breach schedules, run 1 completes near 06:00 and the cancel step deletes
// them and publishes SLA_MET. Late data at 07:30 starts run 2; while it runs,
// a watchdog pass creates no schedule for the date, and at 08:30 nothing is
// due to fire. Run 2 completes after the breach, and a manual RERUN_REQUEST
// then runs 3. Neither rerun publishes an SLA alert: SLA_MET stays the only
// one and is recorded on the trigger row, whose firstCompletedAt keeps run
// 1's completion time while completedAt moves to run 3's. Each execution is
// waited for, so its cancel step has run before the counts are checked.
func TestScenarioSLAVerdictFirstRun(t *testing.T) {
	const id = "sla-first-run"
	start, date := startDay(t)
	at := func(hour, minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), hour, minute, 0, 0, time.UTC)
	}
	cfg := scenarioConfig(id)
	cfg.SLA = &types.SLAConfig{Deadline: slaDeadline, ExpectedDuration: slaExpected}
	cfg.PostRun = &types.PostRunConfig{WatchWindow: "4h"}
	putConfig(t, cfg)
	jt, vp, jc := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)
	late, accepted, met := string(types.EventLateDataArrival), string(types.EventRerunAccepted), string(types.EventSLAMet)

	invokeWatchdog(t)
	if _, n := dueSchedules(t, id, at(8, 0)); n != 2 {
		t.Fatalf("%s schedules after the 06:00 watchdog = %d, want 2", id, n)
	}
	writeReady(t, id, date)
	run1 := waitLaunch(t, id, 1)
	reportJob(t, id, date, run1, types.JobEventSuccess)
	waitCompleted(t, id, date)
	firstDone := triggerAttr(t, id, date, "completedAt")
	if firstDone == "" || triggerAttr(t, id, date, "firstCompletedAt") != firstDone {
		t.Fatalf("%s firstCompletedAt after run 1 = %q, want completedAt %q", id, triggerAttr(t, id, date, "firstCompletedAt"), firstDone)
	}
	waitExecutionDone(t, run1)
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, jc: 1, met: 1})
	assertDetails(t, id, date, met, slaDetail("cancel", types.TriggerStatusCompleted, at(8, 0)))
	if _, n := dueSchedules(t, id, at(8, 0)); n != 0 {
		t.Fatalf("%s schedules after run 1 = %d, want 0", id, n)
	}

	advanceTo(t, at(7, 30))
	writeSensor(t, id, scenarioSensor, map[string]interface{}{"status": "ready", "date": date, "attempt": 2})
	run2 := waitLaunch(t, id, 2)
	waitEvents(t, id, date, map[string]int{jt: 3, vp: 2, jc: 1, met: 1, late: 1, accepted: 1})
	invokeWatchdog(t)
	if _, n := dueSchedules(t, id, at(8, 0)); n != 0 {
		t.Fatalf("%s schedules after the 07:30 watchdog, run 2 RUNNING = %d, want 0", id, n)
	}
	assertNothingFires(t, id, at(8, 30))
	reportJob(t, id, date, run2, types.JobEventSuccess)
	waitCompleted(t, id, date)
	waitExecutionDone(t, run2)
	waitEvents(t, id, date, map[string]int{jt: 3, vp: 2, jc: 2, met: 1, late: 1, accepted: 1})

	putItem(t, map[string]ddbtypes.AttributeValue{
		"PK":          &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(id)},
		"SK":          &ddbtypes.AttributeValueMemberS{Value: types.RerunRequestSK(cronScheduleID, date)},
		"reason":      &ddbtypes.AttributeValueMemberS{Value: "manual"},
		"requestedAt": &ddbtypes.AttributeValueMemberS{Value: mockNow(t).UTC().Format(time.RFC3339)},
	})
	run3 := waitLaunch(t, id, 3)
	reportJob(t, id, date, run3, types.JobEventSuccess)
	waitExecutionDone(t, run3)
	waitCompleted(t, id, date)
	waitEvents(t, id, date, map[string]int{jt: 4, vp: 3, jc: 3, met: 1, late: 1, accepted: 2})

	waitAlerts(t, id, date, alert{id, date, jc}, alert{id, date, jc}, alert{id, date, jc},
		alert{id, date, met}, alert{id, date, late}, alert{id, date, accepted}, alert{id, date, accepted})
	waitEvents(t, id, date, map[string]int{jt: 4, vp: 3, jc: 3, met: 1, late: 1, accepted: 2})
	assertLaunches(t, id, 3)
	assertTriggerStatus(t, id, date, types.TriggerStatusCompleted)
	if got := triggerAttr(t, id, date, "slaVerdict"); got != met {
		t.Fatalf("%s slaVerdict for %s = %q, want %s", id, date, got, met)
	}
	if first, last := triggerAttr(t, id, date, "firstCompletedAt"), triggerAttr(t, id, date, "completedAt"); first != firstDone || last == firstDone {
		t.Fatalf("%s firstCompletedAt/completedAt after run 3 = %q %q, want %q and a later completedAt", id, first, last, firstDone)
	}
}
