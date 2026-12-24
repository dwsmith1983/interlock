//go:build e2e

package e2e

import (
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A critical pipeline (10m reminders) whose run ended with its outcome
// unknown: the trigger row is FAILED_FINAL, as CompleteTrigger leaves it, and
// the run's fail row has category OUTCOME_UNKNOWN, as the orchestrator writes
// it for a lambda job still running at the end of its wait. The stream-router
// publishes one JOB_OUTCOME_UNKNOWN (Slack and the critical SNS topic), no
// JOB_FAILED, and opens the problem. A pass 10m30s after it opened sends one
// ALERT_REMINDER. Once the trigger row is COMPLETED, as a rerun that succeeded
// leaves it, a pass deletes the problem row and sends nothing. The orchestrator
// itself does not run here: not its Lambda wait, not launchInterrupted.
func TestScenarioOutcomeUnknown(t *testing.T) {
	const id = "outcome-unknown"
	_, date := startDay(t)
	putMapping(t, types.Mapping{Pipelines: map[string]types.PipelineLevel{id: {Criticality: types.LevelCritical}},
		Levels: map[string]types.LevelConfig{types.LevelCritical: {Reminder: "10m"}}})
	t.Cleanup(func() { putMapping(t, types.Mapping{}) })
	putConfig(t, scenarioConfig(id))
	unknown, reminder := string(types.EventJobOutcomeUnknown), string(types.EventAlertReminder)
	setTrigger := func(status string) {
		t.Helper()
		putItem(t, map[string]ddbtypes.AttributeValue{
			"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(id)},
			"SK":     &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(cronScheduleID, date)},
			"status": &ddbtypes.AttributeValueMemberS{Value: status},
		})
	}

	setTrigger(types.TriggerStatusFailedFinal)
	now := mockNow(t)
	ctx, cancel := callCtx()
	_, err := ddb.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String(joblogTable), Item: map[string]ddbtypes.AttributeValue{
		"PK":       &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(id)},
		"SK":       &ddbtypes.AttributeValueMemberS{Value: types.JobSK(cronScheduleID, date, strconv.FormatInt(now.UnixMilli(), 10))},
		"event":    &ddbtypes.AttributeValueMemberS{Value: types.JobEventFail},
		"runId":    &ddbtypes.AttributeValueMemberS{Value: id + "-run"},
		"category": &ddbtypes.AttributeValueMemberS{Value: string(types.FailureOutcomeUnknown)},
		"error":    &ddbtypes.AttributeValueMemberS{Value: "lambda job still running"},
		"ttl":      &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(now.Add(jobRowTTL).Unix(), 10)},
	}})
	cancel()
	if err != nil {
		t.Fatalf("write the OUTCOME_UNKNOWN row: %v", err)
	}
	waitEvents(t, id, date, map[string]int{unknown: 1})
	row := problemRow(t, id, date, unknown)
	seen, _ := row["firstSeen"].(*ddbtypes.AttributeValueMemberS)
	if seen == nil {
		t.Fatalf("%s problem row = %v after the event, want one with firstSeen", unknown, row)
	}
	firstSeen, err := time.Parse(time.RFC3339, seen.Value)
	if err != nil {
		t.Fatalf("%s problem row firstSeen %q: %v", unknown, seen.Value, err)
	}

	// 30 s past the interval gives the ticking mock clock slack both ways.
	advanceTo(t, firstSeen.Add(10*time.Minute+30*time.Second))
	invokeWatchdog(t)
	waitEvents(t, id, date, map[string]int{unknown: 1, reminder: 1}, []string{unknown, reminder})
	assertDetails(t, id, date, reminder, map[string]any{"problemType": unknown, "reminder": float64(1)})

	setTrigger(types.TriggerStatusCompleted)
	advanceTo(t, firstSeen.Add(20*time.Minute+30*time.Second))
	invokeWatchdog(t)
	if row := problemRow(t, id, date, unknown); row != nil {
		t.Fatalf("%s problem row = %v after the run completed, want it deleted", unknown, row)
	}
	waitEvents(t, id, date, map[string]int{unknown: 1, reminder: 1})
	waitAlerts(t, id, date, alert{id, date, unknown}, alert{id, date, reminder})
	summary := snsSummary(types.LevelCritical, id, unknown, date)
	waitSNS(t, types.LevelCritical, id, date, summary, strings.Replace(summary, " key=", " (open 10m, reminder 1) key=", 1))
}
