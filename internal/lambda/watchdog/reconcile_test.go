package watchdog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// reconcileQueries records a pass's sensor and trigger Queries on the
// control table: the SENSOR# rows read and the trigger Queries per pipeline.
type reconcileQueries struct {
	sensorRows []string
	triggers   map[string]int
	afterTrig  func() // runs once a trigger Query has answered
}

func watchReconcileQueries(t *testing.T, d *lambda.Deps) *reconcileQueries {
	t.Helper()
	q := &reconcileQueries{triggers: map[string]int{}}
	fake := d.Store.Client.(*storetest.FakeDynamo)
	next := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		out, err := next(ctx, in)
		prefix, _ := in.ExpressionAttributeValues[":prefix"].(*ddbtypes.AttributeValueMemberS)
		from, _ := in.ExpressionAttributeValues[":from"].(*ddbtypes.AttributeValueMemberS)
		switch {
		case aws.ToString(in.TableName) != "control" || err != nil:
		case prefix != nil && strings.HasPrefix(prefix.Value, "SENSOR#"):
			if !aws.ToBool(in.ConsistentRead) {
				t.Error("sensor Query is not strongly consistent")
			}
			for _, item := range out.Items {
				q.sensorRows = append(q.sensorRows, item["SK"].(*ddbtypes.AttributeValueMemberS).Value)
			}
		case from != nil && strings.HasPrefix(from.Value, "TRIGGER#"):
			q.triggers[strings.TrimPrefix(in.ExpressionAttributeValues[":pk"].(*ddbtypes.AttributeValueMemberS).Value, types.PipelinePK(""))]++
			if q.afterTrig != nil {
				q.afterTrig()
			}
		}
		return out, err
	}
	return q
}

// TestReconcile_ReadsTriggerKeyOnly: reconciliation reads only the rows that
// begin with the trigger key's sensor key, and checks the # boundary itself:
// upstream2 is read but not acted on, other is not read. Both dates of
// upstream share one trigger Query.
func TestReconcile_ReadsTriggerKeyOnly(t *testing.T) {
	d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.SLA = nil })
	sfnFake := &countingSFN{}
	d.SFNClient = sfnFake
	ctx := context.Background()
	for key, date := range map[string]string{"upstream": slaTestDate, "upstream#2026-03-09": "2026-03-09", "upstream2": "2026-03-08", "other": "2026-03-07"} {
		must(t, d.Store.WriteSensor(ctx, "p", key, map[string]interface{}{"date": date}))
	}
	q := watchReconcileQueries(t, d)

	must(t, reconcileSensorTriggers(ctx, d))

	slices.Sort(q.sensorRows)
	if want := []string{"SENSOR#upstream", "SENSOR#upstream#2026-03-09", "SENSOR#upstream2"}; !slices.Equal(q.sensorRows, want) {
		t.Errorf("sensor rows read %v, want %v", q.sensorRows, want)
	}
	var dates []string
	for _, e := range rec.details {
		dates = append(dates, e.Date)
	}
	slices.Sort(dates)
	if want := []string{"2026-03-09", slaTestDate}; sfnFake.calls != 2 || !slices.Equal(dates, want) || q.triggers["p"] != 1 {
		t.Errorf("%d starts, events for %v, %d trigger Queries; want 2, %v and 1", sfnFake.calls, dates, q.triggers["p"], want)
	}
}

// TestReconcile_DaysAfterCutoff: a date is reconciled until 8 days after its
// cutoff, however old the date itself is, and past that is skipped with no
// trigger read. The clock is 09:00 UTC on slaTestDate.
func TestReconcile_DaysAfterCutoff(t *testing.T) {
	tests := []struct {
		name, date, cutoff, zone string
		offset                   int
		wantEvent                types.EventDetailType
		wantStatus               string
	}{
		{name: "long cutoff, 9 days old, closed", date: "2026-03-01", cutoff: "23:59", offset: 7,
			wantEvent: types.EventSensorDeadlineExpired, wantStatus: types.TriggerStatusFailedFinal},
		{name: "long cutoff, over 8 days old, open, started", date: "2026-03-02", cutoff: "23:59", offset: 7, zone: "Pacific/Pago_Pago",
			wantEvent: types.EventTriggerRecovered, wantStatus: types.TriggerStatusRunning},
		{name: "a minute inside 8 days after the cutoff, closed", date: "2026-03-02", cutoff: "09:01",
			wantEvent: types.EventSensorDeadlineExpired, wantStatus: types.TriggerStatusFailedFinal},
		{name: "8 days after the cutoff, skipped", date: "2026-03-02", cutoff: "09:00"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
				c.SLA, c.Schedule.Timezone = nil, tt.zone
				c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = tt.cutoff, tt.offset
			})
			d.SFNClient = &countingSFN{}
			must(t, d.Store.WriteSensor(context.Background(), "p", "upstream", map[string]interface{}{"date": tt.date}))
			q := watchReconcileQueries(t, d)

			must(t, reconcileSensorTriggers(context.Background(), d))

			var wantEvents []string
			wantQueries := 0
			if tt.wantEvent != "" {
				wantEvents, wantQueries = []string{string(tt.wantEvent)}, 1
			}
			if !slices.Equal(rec.events, wantEvents) || q.triggers["p"] != wantQueries {
				t.Errorf("events %v, %d trigger Queries; want %v and %d", rec.events, q.triggers["p"], wantEvents, wantQueries)
			}
			var status string
			if row := mem.Get("control", types.PipelinePK("p"), types.TriggerSK("stream", tt.date)); row != nil {
				status = row["status"].(*ddbtypes.AttributeValueMemberS).Value
			}
			if status != tt.wantStatus {
				t.Errorf("trigger status = %q, want %q", status, tt.wantStatus)
			}
		})
	}
}

// TestReconcile_TriggerQueryFails: a failed trigger Query is logged and ends
// reconciliation for that pipeline only.
func TestReconcile_TriggerQueryFails(t *testing.T) {
	reconcile := func(ctx context.Context, d *lambda.Deps) error {
		for _, id := range []string{"p", "q"} {
			for _, date := range []string{"2026-03-09", slaTestDate} {
				if err := d.Store.WriteSensor(ctx, id, "upstream#"+date, map[string]interface{}{"date": date}); err != nil {
					return err
				}
			}
		}
		return reconcileSensorTriggers(ctx, d)
	}
	triggerQueryFails(t, reconcile, "trigger lookup failed during reconciliation", func(c *types.PipelineConfig) {
		c.SLA, c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = nil, "08:00", 0
	})
}

// TestReconcile_TriggerWrittenAfterQuery: a run that starts between the
// trigger Query and the reconciler's lock keeps its row, and the reconciler
// starts nothing, as the lock is taken only when no row exists.
func TestReconcile_TriggerWrittenAfterQuery(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.SLA = nil })
	sfnFake := &countingSFN{}
	d.SFNClient = sfnFake
	must(t, d.Store.WriteSensor(context.Background(), "p", "upstream", map[string]interface{}{"date": slaTestDate}))
	q := watchReconcileQueries(t, d)
	q.afterTrig = func() {
		mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", types.TriggerSK("stream", slaTestDate), "status", types.TriggerStatusRunning, "startedAt", "other"))
	}

	must(t, reconcileSensorTriggers(context.Background(), d))

	startedAt, _ := mem.Get("control", types.PipelinePK("p"), types.TriggerSK("stream", slaTestDate))["startedAt"].(*ddbtypes.AttributeValueMemberS)
	if sfnFake.calls != 0 || len(rec.events) != 0 || q.triggers["p"] != 1 || startedAt == nil || startedAt.Value != "other" {
		t.Errorf("%d starts, events %v, %d trigger Queries, startedAt %v; want none, none, 1 and the other run's", sfnFake.calls, rec.events, q.triggers["p"], startedAt)
	}
}

// TestReconcile_SensorQueryFails: a failed sensor Query is logged and skips
// that pipeline for the pass, while the other pipeline is still reconciled.
// The first pipeline queried fails, so a pass that stopped there would
// reconcile nothing.
func TestReconcile_SensorQueryFails(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
		c.SLA, c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = nil, "08:00", 0
	})
	var cfg types.PipelineConfig
	must(t, json.Unmarshal([]byte(mem.Get("control", types.PipelinePK("p"), types.ConfigSK)["config"].(*ddbtypes.AttributeValueMemberS).Value), &cfg))
	cfg.Pipeline.ID = "q"
	data, err := json.Marshal(cfg)
	must(t, err)
	mem.Put("control", storetest.ConfigRow(types.PipelinePK("q"), string(data)))
	ctx := context.Background()
	for _, id := range []string{"p", "q"} {
		for _, date := range []string{"2026-03-09", slaTestDate} {
			must(t, d.Store.WriteSensor(ctx, id, "upstream#"+date, map[string]interface{}{"date": date}))
		}
	}
	var logs bytes.Buffer
	d.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	fake := d.Store.Client.(*storetest.FakeDynamo)
	next, failed := fake.QueryFn, ""
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if prefix, _ := in.ExpressionAttributeValues[":prefix"].(*ddbtypes.AttributeValueMemberS); prefix != nil && prefix.Value == types.SensorSK("upstream") {
			id := strings.TrimPrefix(in.ExpressionAttributeValues[":pk"].(*ddbtypes.AttributeValueMemberS).Value, types.PipelinePK(""))
			if failed == "" || failed == id {
				failed = id
				return nil, errors.New("query failed")
			}
		}
		return next(ctx, in)
	}

	must(t, reconcileSensorTriggers(ctx, d))

	other := map[string]string{"p": "q", "q": "p"}[failed]
	var got []string
	for _, e := range rec.details {
		got = append(got, e.PipelineID)
	}
	var rows []string
	for _, date := range []string{"2026-03-09", slaTestDate} {
		if mem.Get("control", types.PipelinePK(failed), types.TriggerSK("stream", date)) != nil {
			rows = append(rows, date)
		}
	}
	if !slices.Equal(got, []string{other, other}) || len(rows) != 0 {
		t.Errorf("events for %v, trigger rows of %q for %v; want two events for %q and no rows", got, failed, rows, other)
	}
	if out := logs.String(); !strings.Contains(out, `level=ERROR msg="failed to get sensors for reconciliation" pipelineId=`+failed) {
		t.Errorf("want the sensor read failure logged for %q; logs: %s", failed, out)
	}
}

// TestReconcile_OneAttemptPerDate: two trigger key rows naming one date give
// it one start attempt per pass. A start that fails is tried again on the
// next pass, not by the second row in the same pass.
func TestReconcile_OneAttemptPerDate(t *testing.T) {
	d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.SLA = nil })
	sfnFake := &countingSFN{err: errors.New("execution limit exceeded")}
	d.SFNClient = sfnFake
	ctx := context.Background()
	for _, key := range []string{"upstream", "upstream#" + slaTestDate} {
		must(t, d.Store.WriteSensor(ctx, "p", key, map[string]interface{}{"date": slaTestDate}))
	}

	must(t, reconcileSensorTriggers(ctx, d))
	firstPass := sfnFake.calls
	sfnFake.err = nil
	must(t, reconcileSensorTriggers(ctx, d))

	if want := []string{string(types.EventTriggerRecovered)}; firstPass != 1 || sfnFake.calls != 2 || !slices.Equal(rec.events, want) {
		t.Errorf("start attempts %d in the failing pass and %d in all, events %v; want 1, 2 and %v", firstPass, sfnFake.calls, rec.events, want)
	}
}

// TestReconcile_SkipsDatelessRow: a passing trigger key row with no valid run
// date is skipped with an info log naming the defect, and is not reported
// (the stream-router reports it). A dated row of the same key still starts.
func TestReconcile_SkipsDatelessRow(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.SLA = nil })
	sfnFake := &countingSFN{}
	d.SFNClient = sfnFake
	var logs bytes.Buffer
	d.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	ctx := context.Background()
	for key, data := range map[string]map[string]interface{}{
		"upstream":            {"complete": true},
		"upstream#bad-hour":   {"date": "2026-03-08", "hour": "24"},
		"upstream#2026-03-09": {"date": "2026-03-09"},
	} {
		must(t, d.Store.WriteSensor(ctx, "p", key, data))
	}

	must(t, reconcileSensorTriggers(ctx, d))

	if want := []string{string(types.EventTriggerRecovered)}; sfnFake.calls != 1 || !slices.Equal(rec.events, want) {
		t.Fatalf("%d starts, events %v; want 1 and %v", sfnFake.calls, rec.events, want)
	}
	if mem.Get("control", types.PipelinePK("p"), types.TriggerSK("stream", "2026-03-09")) == nil {
		t.Error("no trigger row for 2026-03-09")
	}
	for _, want := range []string{
		`level=INFO msg="sensor names no valid run date, not reconciled" pipelineId=p sensor=upstream reason="the row has no date field"`,
		`level=INFO msg="sensor names no valid run date, not reconciled" pipelineId=p sensor=upstream#bad-hour reason="hour \"24\" is not 00 to 23"`,
	} {
		if !strings.Contains(logs.String(), want) {
			t.Errorf("logs lack %s\nlogs: %s", want, logs.String())
		}
	}
}
