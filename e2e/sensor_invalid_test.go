//go:build e2e

package e2e

import (
	"fmt"
	"maps"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// A passing trigger sensor with no date starts nothing: no trigger row, no
// launch, one SENSOR_INVALID (Slack and the critical SNS topic, as the
// pipeline is unmapped) and its marker. A second dateless write adds no
// event, and a watchdog pass starts nothing. A dated write then starts the
// run, which completes. A dateless post-run sensor after completion is
// reported under its post-run rule key, with no post-run verdict or drift.
func TestScenarioSensorWithoutDate(t *testing.T) {
	const id, postRunSensor = "sensor-without-date", "row-count"
	_, date := startDay(t)
	cfg := scenarioConfig(id)
	cfg.PostRun = &types.PostRunConfig{Rules: []types.ValidationRule{{Key: postRunSensor, Check: types.CheckExists}}}
	putConfig(t, cfg)
	invalid, jt, vp, jc := string(types.EventSensorInvalid), string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)
	noDate := "the row has no date field"

	writeSensor(t, id, scenarioSensor, map[string]interface{}{"status": "ready"})
	waitEvents(t, id, date, map[string]int{invalid: 1})
	assertDetails(t, id, date, invalid, map[string]any{"sensorKey": scenarioSensor, "role": "trigger", "reason": noDate})
	assertControlRow(t, id, "SENSOR_INVALID#"+scenarioSensor+"#missing-date")

	writeSensor(t, id, scenarioSensor, map[string]interface{}{"status": "ready", "attempt": 2})
	invokeWatchdog(t)
	assertTriggerStatus(t, id, date, "")
	assertLaunches(t, id, 0)

	// The dated write follows the second dateless one on the same key, so the
	// stream hands it to the router after that one: once the run has started,
	// the second dateless write was handled.
	writeReady(t, id, date)
	run := waitLaunch(t, id, 1)
	reportJob(t, id, date, run, types.JobEventSuccess)
	waitCompleted(t, id, date)
	waitEvents(t, id, date, map[string]int{invalid: 1, jt: 2, vp: 1, jc: 1})

	writeSensor(t, id, postRunSensor, map[string]interface{}{"count": 5})
	waitEvents(t, id, date, map[string]int{invalid: 2, jt: 2, vp: 1, jc: 1})
	assertDetails(t, id, date, invalid,
		map[string]any{"sensorKey": scenarioSensor, "role": "trigger", "reason": noDate},
		map[string]any{"sensorKey": postRunSensor, "role": "post-run", "reason": noDate})
	assertControlRow(t, id, "SENSOR_INVALID#"+postRunSensor+"#missing-date")
	assertLaunches(t, id, 1)

	waitAlerts(t, id, date, alert{id, "", invalid}, alert{id, date, jc}, alert{id, "", invalid})
	summary := "CRITICAL " + id + " " + invalid
	waitSNS(t, types.LevelCritical, id, date, summary, summary)
}

// waitEventCounts waits until the pipeline's events, of any date, are exactly
// want (type -> count). It is for events about a pipeline as a whole, such as
// a bad RUN# row's WATCHDOG_DEGRADED, which carries no run date.
func waitEventCounts(t *testing.T, pipeline string, want map[string]int) {
	t.Helper()
	var got map[string]int
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("%s: last event counts read: %v", pipeline, got)
		}
	})
	waitFor(t, settleTimeout, fmt.Sprintf("%s events %v", pipeline, want), func() bool {
		got = map[string]int{}
		for _, e := range events(t, pipeline) {
			got[e.Type]++
		}
		return maps.Equal(got, want)
	})
}

// assertControlRow fails unless the pipeline has a control row with sk.
func assertControlRow(t *testing.T, pipeline, sk string) {
	t.Helper()
	ctx, cancel := callCtx()
	defer cancel()
	out, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      aws.String(controlTable),
		ConsistentRead: aws.Bool(true),
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipeline)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: sk},
		},
	})
	if err != nil {
		t.Fatalf("get %s row %s: %v", pipeline, sk, err)
	}
	if out.Item == nil {
		t.Fatalf("%s has no %s row", pipeline, sk)
	}
}
