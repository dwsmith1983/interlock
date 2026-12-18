package stream

import (
	"context"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// invalidMarker is pipeline p's SENSOR_INVALID marker for ruleKey and code.
func invalidMarker(mem *storetest.Mem, ruleKey, code string) bool {
	return mem.Get("control", types.PipelinePK("p"), "SENSOR_INVALID#"+ruleKey+"#"+code) != nil
}

// sensorInvalid is the SENSOR_INVALID event for p's sensorKey under role.
func sensorInvalid(role, sensorKey, reason string) publishedEvent {
	outcome := "nothing started"
	if role == "rule" {
		outcome = "its rule does not count it"
	}
	return publishedEvent{Type: string(types.EventSensorInvalid), PipelineID: "p",
		Message: role + " sensor " + sensorKey + " of p names no valid run date, " + outcome + ": " + reason,
		Detail:  map[string]interface{}{"sensorKey": sensorKey, "role": role, "reason": reason}}
}

const noDateReason = "the row has no date field"

// TestSensorEvent_Dateless: a trigger sensor that passes the condition but
// names no valid run date starts nothing (no trigger row, no execution) and
// publishes one SENSOR_INVALID with no date, in dry run too. One marker per
// rule key and defect keeps later writes quiet, per-period keys included; a
// different defect is reported. A sensor that fails the condition is not
// reported. A failed publish deletes the marker and fails the record, so the
// redelivery reports it.
func TestSensorEvent_Dateless(t *testing.T) {
	trigger := &types.TriggerCondition{Key: "upstream", Check: types.CheckEquals, Field: "status", Value: "ready", Cutoff: "23:59", CutoffDayOffset: 7}
	ready := events.NewStringAttribute("ready")
	noDate := map[string]events.DynamoDBAttributeValue{"status": ready}
	badHour := map[string]events.DynamoDBAttributeValue{"status": ready, "date": events.NewStringAttribute("2026-03-07"), "hour": events.NewStringAttribute("24")}
	world := func(t *testing.T, dry bool) (*datedEventBridge, *countingSFN, *storetest.Mem, func(string, map[string]events.DynamoDBAttributeValue) error) {
		d, mem, sfnFake, inner := jobWorld(t, types.PipelineConfig{
			Pipeline: types.PipelineIdentity{ID: "p"},
			Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: trigger},
			Job:      types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
			DryRun:   dry,
		})
		eb := &datedEventBridge{recordingEventBridge: inner}
		d.EventBridge = eb
		write := func(key string, data map[string]events.DynamoDBAttributeValue) error {
			return handleRecord(context.Background(), d, sensorRecordWith(key, data))
		}
		return eb, sfnFake, mem, write
	}
	startedNothing := func(t *testing.T, sfnFake *countingSFN, mem *storetest.Mem) {
		t.Helper()
		if sfnFake.calls != 0 {
			t.Errorf("StartExecution calls = %d, want 0", sfnFake.calls)
		}
		if got := triggerRows(mem); len(got) != 0 {
			t.Errorf("trigger rows = %v, want none", got)
		}
	}

	for _, dry := range []bool{false, true} {
		name := "live"
		if dry {
			name = "dry run"
		}
		t.Run("DatelessTriggerSensorStartsNothing/"+name, func(t *testing.T) {
			eb, sfnFake, mem, write := world(t, dry)
			if err := write("upstream", noDate); err != nil {
				t.Fatalf("handleRecord: %v", err)
			}
			startedNothing(t, sfnFake, mem)
			if want := []publishedEvent{sensorInvalid("trigger", "upstream", noDateReason)}; !reflect.DeepEqual(eb.events, want) {
				t.Fatalf("events = %+v, want %+v", eb.events, want)
			}
			if !slices.Equal(eb.dates, []string{""}) {
				t.Errorf("event dates = %q, want one empty date", eb.dates)
			}
			if !invalidMarker(mem, "upstream", "missing-date") {
				t.Error("SENSOR_INVALID#upstream#missing-date marker missing")
			}
		})
	}

	t.Run("DatelessSensorFailingConditionNotReported", func(t *testing.T) {
		eb, sfnFake, mem, write := world(t, false)
		if err := write("upstream", map[string]events.DynamoDBAttributeValue{"status": events.NewStringAttribute("running")}); err != nil {
			t.Fatalf("handleRecord: %v", err)
		}
		startedNothing(t, sfnFake, mem)
		if len(eb.events) != 0 || invalidMarker(mem, "upstream", "missing-date") {
			t.Fatalf("events %+v, marker %v; want none", eb.events, invalidMarker(mem, "upstream", "missing-date"))
		}
	})

	t.Run("SecondDatelessWriteNotReported", func(t *testing.T) {
		eb, sfnFake, mem, write := world(t, false)
		for _, key := range []string{"upstream#a", "upstream#b", "upstream"} {
			if err := write(key, noDate); err != nil {
				t.Fatalf("handleRecord %s: %v", key, err)
			}
		}
		if err := write("upstream", badHour); err != nil {
			t.Fatalf("handleRecord bad hour: %v", err)
		}
		startedNothing(t, sfnFake, mem)
		want := []publishedEvent{
			sensorInvalid("trigger", "upstream#a", noDateReason),
			sensorInvalid("trigger", "upstream", `hour "24" is not 00 to 23`),
		}
		if !reflect.DeepEqual(eb.events, want) || !invalidMarker(mem, "upstream", "bad-hour") {
			t.Fatalf("events = %+v, bad-hour marker %v; want %+v and a marker", eb.events, invalidMarker(mem, "upstream", "bad-hour"), want)
		}
	})

	t.Run("FailedPublishClearsMarkerAndFailsRecord", func(t *testing.T) {
		eb, sfnFake, mem, write := world(t, false)
		eb.fail = 1
		if err := write("upstream", noDate); err == nil {
			t.Fatal("handleRecord = nil, want the publish error")
		}
		if invalidMarker(mem, "upstream", "missing-date") || len(eb.events) != 0 {
			t.Fatalf("after a failed publish: marker %v, events %+v; want no marker and no event",
				invalidMarker(mem, "upstream", "missing-date"), eb.events)
		}
		if err := write("upstream", noDate); err != nil {
			t.Fatalf("redelivery: %v", err)
		}
		startedNothing(t, sfnFake, mem)
		if want := []publishedEvent{sensorInvalid("trigger", "upstream", noDateReason)}; !reflect.DeepEqual(eb.events, want) ||
			!invalidMarker(mem, "upstream", "missing-date") {
			t.Fatalf("redelivery: events %+v, marker %v; want %+v and a marker", eb.events, invalidMarker(mem, "upstream", "missing-date"), want)
		}
	})
}

// triggerRows lists the SK of every TRIGGER# row in mem's control table.
func triggerRows(mem *storetest.Mem) []string {
	var sks []string
	for _, row := range mem.Items("control") {
		if sk := strAttr(row["SK"]); strings.HasPrefix(sk, "TRIGGER#") {
			sks = append(sks, sk)
		}
	}
	return sks
}

// TestPostRunSensor_Dateless: a post-run sensor with no valid run date is
// reported once, keyed on its post-run rule, before any trigger read: no
// verdict, drift, baseline, arrival marker or rerun request, live or dry run,
// though the date it means has a completed run.
func TestPostRunSensor_Dateless(t *testing.T) {
	const date = "2026-03-10"
	for _, dry := range []bool{false, true} {
		name := "DatelessRejected/live"
		if dry {
			name = "DatelessRejected/dry run"
		}
		t.Run(name, func(t *testing.T) {
			d, mem, _, eb := jobWorld(t, types.PipelineConfig{
				Pipeline: types.PipelineIdentity{ID: "p"},
				Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}},
				Job:      types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
				PostRun:  &types.PostRunConfig{Rules: []types.ValidationRule{{Key: "row-count", Check: types.CheckExists}}},
				DryRun:   dry,
			})
			mem.Put("control", completedRow(date, "2026-03-10T12:00:00Z"))
			seedDryRunMarker(mem, date, "2026-03-10T11:00:00Z")
			now := mustTime(t, "2026-03-10T13:00:00Z")
			d.NowFunc = func() time.Time { return now }
			before := len(mem.Items("control"))
			record := sensorRecordWith("row-count#x", map[string]events.DynamoDBAttributeValue{"count": events.NewNumberAttribute("5")})

			for range 2 {
				if err := handleRecord(context.Background(), d, record); err != nil {
					t.Fatalf("handleRecord: %v", err)
				}
			}

			if want := []publishedEvent{sensorInvalid("post-run", "row-count#x", noDateReason)}; !reflect.DeepEqual(eb.events, want) {
				t.Fatalf("events = %+v, want %+v", eb.events, want)
			}
			if !invalidMarker(mem, "row-count", "missing-date") {
				t.Error("SENSOR_INVALID#row-count#missing-date marker missing")
			}
			if after := len(mem.Items("control")); after != before+1 {
				t.Errorf("control rows %d -> %d, want only the marker added: %v", before, after, mem.Items("control"))
			}
		})
	}
}

// TestRuleSensor_Dateless: a write to a validation rule's sensor key, plain or
// per-period, that names no valid run date is reported once per rule key and
// defect with role rule, and starts nothing. A dated write is not reported. A
// key that is both the trigger key and a rule key is reported once: as the
// trigger when it passes the condition, as the rule when it fails it. A
// failed publish fails the record, so the redelivery reports it.
func TestRuleSensor_Dateless(t *testing.T) {
	cfg := types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "p"},
		Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckEquals, Field: "status", Value: "ready", Cutoff: "23:59", CutoffDayOffset: 7}},
		Validation: types.ValidationConfig{Trigger: "ALL", Rules: []types.ValidationRule{
			{Key: "orders", Check: types.CheckExists}, {Key: "upstream", Check: types.CheckExists}}},
		Job: types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
	}
	count := events.NewNumberAttribute("5")
	noDate := map[string]events.DynamoDBAttributeValue{"count": count}
	badDate := map[string]events.DynamoDBAttributeValue{"count": count, "date": events.NewStringAttribute("2026-13-45")}
	dated := map[string]events.DynamoDBAttributeValue{"count": count, "date": events.NewStringAttribute("2026-03-10")}
	world := func(t *testing.T) (*datedEventBridge, *countingSFN, *storetest.Mem, func(string, map[string]events.DynamoDBAttributeValue) error) {
		d, mem, sfnFake, inner := jobWorld(t, cfg)
		eb := &datedEventBridge{recordingEventBridge: inner}
		d.EventBridge = eb
		return eb, sfnFake, mem, func(key string, data map[string]events.DynamoDBAttributeValue) error {
			return handleRecord(context.Background(), d, sensorRecordWith(key, data))
		}
	}

	t.Run("MissingThenInvalidReportedOncePerDefect", func(t *testing.T) {
		eb, sfnFake, mem, write := world(t)
		for _, w := range []struct {
			key  string
			data map[string]events.DynamoDBAttributeValue
		}{{"orders", noDate}, {"orders#2026-03-10", noDate}, {"orders", badDate}, {"orders#2026-03-10", badDate}, {"orders", dated}} {
			if err := write(w.key, w.data); err != nil {
				t.Fatalf("handleRecord %s: %v", w.key, err)
			}
		}
		want := []publishedEvent{
			sensorInvalid("rule", "orders", noDateReason),
			sensorInvalid("rule", "orders", `date "2026-13-45" is not YYYY-MM-DD or YYYYMMDD`),
		}
		if !reflect.DeepEqual(eb.events, want) {
			t.Fatalf("events = %+v, want %+v", eb.events, want)
		}
		if !invalidMarker(mem, "orders", "missing-date") || !invalidMarker(mem, "orders", "bad-date") {
			t.Error("SENSOR_INVALID#orders markers missing")
		}
		if sfnFake.calls != 0 || len(triggerRows(mem)) != 0 {
			t.Errorf("StartExecution calls %d, trigger rows %v; want none", sfnFake.calls, triggerRows(mem))
		}
	})

	t.Run("TriggerAndRuleKeyReportedOnce", func(t *testing.T) {
		for status, role := range map[string]string{"ready": "trigger", "running": "rule"} {
			eb, sfnFake, mem, write := world(t)
			data := map[string]events.DynamoDBAttributeValue{"status": events.NewStringAttribute(status)}
			for range 2 {
				if err := write("upstream", data); err != nil {
					t.Fatalf("handleRecord %s: %v", status, err)
				}
			}
			if want := []publishedEvent{sensorInvalid(role, "upstream", noDateReason)}; !reflect.DeepEqual(eb.events, want) {
				t.Errorf("%s: events = %+v, want %+v", status, eb.events, want)
			}
			if sfnFake.calls != 0 || !invalidMarker(mem, "upstream", "missing-date") {
				t.Errorf("%s: StartExecution calls %d, marker %v; want none and a marker", status, sfnFake.calls, invalidMarker(mem, "upstream", "missing-date"))
			}
		}
	})

	t.Run("FailedPublishFailsRecord", func(t *testing.T) {
		eb, _, mem, write := world(t)
		eb.fail = 1
		if err := write("orders", noDate); err == nil {
			t.Fatal("handleRecord = nil, want the publish error")
		}
		if invalidMarker(mem, "orders", "missing-date") {
			t.Fatal("marker left after a failed publish")
		}
		if err := write("orders", noDate); err != nil {
			t.Fatalf("redelivery: %v", err)
		}
		if want := []publishedEvent{sensorInvalid("rule", "orders", noDateReason)}; !reflect.DeepEqual(eb.events, want) {
			t.Fatalf("redelivery: events = %+v, want %+v", eb.events, want)
		}
	})
}
