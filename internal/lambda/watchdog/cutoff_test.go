package watchdog

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// httpJobConfig is the smallest job.config validation accepts for an http job.
var httpJobConfig = map[string]interface{}{"url": "https://example.com/job"}

// dryRunHTTP makes the pipeline a dry run with a valid http job.
func dryRunHTTP(c *types.PipelineConfig) {
	c.DryRun, c.Job.Type, c.Job.Config = true, types.TriggerHTTP, httpJobConfig
}

// TestCheckTriggerDeadlines: each RUN# key whose cutoff passed with no trigger
// row is closed with FAILED_FINAL and one SENSOR_DEADLINE_EXPIRED. Cutoff 14:00
// UTC and one RUN# row for slaTestDate unless a case says otherwise.
func TestCheckTriggerDeadlines(t *testing.T) {
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 3, day, hour, minute, 0, 0, time.UTC) }
	tokyoSLA := func(c *types.PipelineConfig) { c.SLA = &types.SLAConfig{MaxDuration: "2h", Timezone: "Asia/Tokyo"} }
	tests := []struct {
		name     string
		cutoff   string
		offset   int
		tz       string
		keys     []string // nil means slaTestDate
		now      time.Time
		trigger  string // status of an existing trigger row for each key
		jobRow   string // event of a job row for slaTestDate
		passes   int    // 0 means 1
		tweak    func(*types.PipelineConfig)
		wantDate string // the closed key; empty means none
		wantAt   string // cutoffAt of its event
	}{
		{name: "before the cutoff", now: at(10, 13, 55)},
		{name: "after the cutoff", now: at(10, 14, 5), wantDate: slaTestDate, wantAt: "2026-03-10T14:00:00Z"},
		{name: "second pass", now: at(10, 14, 5), passes: 2, wantDate: slaTestDate, wantAt: "2026-03-10T14:00:00Z"},
		{name: "offset 1", cutoff: "02:00", offset: 1, now: at(11, 2, 5), wantDate: slaTestDate, wantAt: "2026-03-11T02:00:00Z"},
		{name: "Tokyo", cutoff: "09:00", tz: "Asia/Tokyo", keys: []string{"2026-03-11"}, now: at(11, 0, 5), wantDate: "2026-03-11", wantAt: "2026-03-11T00:00:00Z"},
		{name: "running trigger row", now: at(10, 14, 5), trigger: types.TriggerStatusRunning},
		{name: "terminal job row", now: at(10, 14, 5), jobRow: types.JobEventSuccess},
		{name: "exhausted job row, no trigger row", now: at(10, 14, 5), jobRow: types.JobEventInfraTriggerExhausted, wantDate: slaTestDate, wantAt: "2026-03-10T14:00:00Z"},
		{name: "released evaluation", now: at(10, 14, 5), jobRow: types.JobEventEvaluationReleased, wantDate: slaTestDate, wantAt: "2026-03-10T14:00:00Z"},
		{name: "one key passed, one ahead", keys: []string{slaTestDate, "2026-03-11"}, now: at(10, 14, 5), wantDate: slaTestDate, wantAt: "2026-03-10T14:00:00Z"},
		{name: "no RUN# rows", keys: []string{}, now: at(10, 14, 5)},
		{name: "malformed key", keys: []string{"2026-3-10"}, now: at(10, 14, 5)},
		{name: "excluded date", keys: []string{"2026-03-14"}, now: at(14, 14, 5), tweak: func(c *types.PipelineConfig) { c.Schedule.Exclude = &types.ExclusionConfig{Weekends: true} }},
		{name: "dry run", now: at(10, 14, 5), tweak: dryRunHTTP},
		{name: "hourly", cutoff: ":45", keys: []string{"2026-03-10T13"}, now: at(10, 14, 50), wantDate: "2026-03-10T13", wantAt: "2026-03-10T14:45:00Z"},
		{name: "hourly key, daily cutoff", keys: []string{"2026-03-10T10"}, now: at(10, 14, 0), wantDate: "2026-03-10T10", wantAt: "2026-03-10T14:00:00Z"},
		{name: "schedule tz over SLA tz, before", cutoff: "09:00", tz: "America/New_York", now: at(10, 12, 30), tweak: tokyoSLA},
		{name: "schedule tz over SLA tz, after", cutoff: "09:00", tz: "America/New_York", now: at(10, 13, 30), tweak: tokyoSLA,
			wantDate: slaTestDate, wantAt: "2026-03-10T13:00:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cutoff := cmp.Or(tt.cutoff, "14:00")
			keys := tt.keys
			if keys == nil {
				keys = []string{slaTestDate}
			}
			d, mem, rec := slaDeps(t, "", tt.jobRow, func(c *types.PipelineConfig) {
				c.SLA, c.Schedule.Timezone = nil, tt.tz
				c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = cutoff, tt.offset
				if tt.tweak != nil {
					tt.tweak(c)
				}
			})
			ctx, pk := context.Background(), types.PipelinePK("p")
			if _, err := d.Store.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String("control"), Key: sItem("PK", pk, "SK", types.RunSK(slaTestDate)),
			}); err != nil {
				t.Fatalf("delete default RUN# row: %v", err)
			}
			for _, key := range keys {
				mem.Put("control", sItem("PK", pk, "SK", types.RunSK(key)))
				if tt.trigger != "" {
					mem.Put("control", sItem("PK", pk, "SK", types.TriggerSK("stream", key), "status", tt.trigger))
				}
			}
			d.NowFunc = func() time.Time { return tt.now }

			for pass := 0; pass < max(tt.passes, 1); pass++ {
				if err := checkTriggerDeadlines(ctx, d); err != nil {
					t.Fatalf("pass %d: checkTriggerDeadlines: %v", pass, err)
				}
			}

			if tt.wantDate == "" {
				if len(rec.events) != 0 {
					t.Fatalf("events = %v, want none", rec.events)
				}
			} else {
				want := map[string]interface{}{"source": "watchdog", "cutoff": cutoff, "cutoffAt": tt.wantAt,
					"actionHint": "cutoff passed and the pipeline did not start; nothing more will start for this date. " +
						"Investigate, then submit a RERUN_REQUEST to run it manually"}
				if len(rec.events) != 1 || rec.events[0] != string(types.EventSensorDeadlineExpired) ||
					rec.details[0].Date != tt.wantDate || !maps.Equal(rec.details[0].Detail, want) {
					t.Fatalf("events = %v with %+v, want one SENSOR_DEADLINE_EXPIRED for %s with %v", rec.events, rec.details, tt.wantDate, want)
				}
			}
			for _, key := range keys {
				wantStatus := tt.trigger
				if key == tt.wantDate {
					wantStatus = types.TriggerStatusFailedFinal
				}
				var got string
				if row := mem.Get("control", pk, types.TriggerSK("stream", key)); row != nil {
					got = row["status"].(*ddbtypes.AttributeValueMemberS).Value
				}
				if got != wantStatus {
					t.Errorf("trigger status for %s = %q, want %q", key, got, wantStatus)
				}
			}
		})
	}
}

// TestCheckTriggerDeadlines_PublishFailureRetries: a failed publish removes the
// FAILED_FINAL row it wrote, so the next pass closes the date and alerts.
func TestCheckTriggerDeadlines_PublishFailureRetries(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
		c.SLA, c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = nil, "08:00", 0
	})
	sk := types.TriggerSK("stream", slaTestDate)
	rec.failEvents = 1
	for pass, want := range []int{0, 1} {
		if err := checkTriggerDeadlines(context.Background(), d); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if closed := mem.Get("control", types.PipelinePK("p"), sk) != nil; len(rec.events) != want || closed != (want == 1) {
			t.Fatalf("pass %d: events %v, trigger row %v; want %d events and row %v", pass, rec.events, closed, want, want == 1)
		}
	}
}

// TestCheckTriggerDeadlines_SeesReconcileClose: in a full pass the start-by
// check reads the trigger rows first, reconciliation then closes the date past
// its 08:30 cutoff, and the cutoff check reads the rows after that, so it
// makes no second attempt to close the date.
func TestCheckTriggerDeadlines_SeesReconcileClose(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
		c.Schedule.Cron, c.SLA, c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = "0 8 * * *", nil, "08:30", 0
	})
	pk, sk := types.PipelinePK("p"), types.TriggerSK("cron", slaTestDate)
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: pk}, "SK": &ddbtypes.AttributeValueMemberS{Value: types.SensorSK("upstream")},
		"data": &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{"date": &ddbtypes.AttributeValueMemberS{Value: slaTestDate}}},
	})
	fake := d.Store.Client.(*storetest.FakeDynamo)
	closes, put := 0, fake.PutItemFn
	fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		if in.Item["SK"].(*ddbtypes.AttributeValueMemberS).Value == sk {
			closes++
		}
		return put(ctx, in)
	}

	if err := HandleWatchdog(context.Background(), d); err != nil {
		t.Fatalf("HandleWatchdog: %v", err)
	}

	if want := []string{string(types.EventScheduleMissed), string(types.EventSensorDeadlineExpired)}; !slices.Equal(rec.events, want) || closes != 1 {
		t.Fatalf("events = %v, FAILED_FINAL writes = %d; want %v and 1", rec.events, closes, want)
	}
	if rec.details[1].Detail["source"] != "reconciliation" {
		t.Errorf("SENSOR_DEADLINE_EXPIRED source = %v, want reconciliation", rec.details[1].Detail["source"])
	}
}

// TestCheckTriggerDeadlines_TriggerQueryFails: a failed trigger Query is
// logged and ends the cutoff check for that pipeline only.
func TestCheckTriggerDeadlines_TriggerQueryFails(t *testing.T) {
	triggerQueryFails(t, checkTriggerDeadlines, "trigger lookup failed in cutoff check", func(c *types.PipelineConfig) {
		c.SLA, c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = nil, "08:00", 0
	})
}

// triggerQueryFails runs check over pipelines p and q, each with two RUN#
// keys due at 09:00, with every trigger Query for the first pipeline queried
// failing. That pipeline gets no event, one Query (the check stops there, so
// its second key adds none) and the error logged with its ID; the other gets
// an event per key. Every trigger Query must be strongly consistent.
func triggerQueryFails(t *testing.T, check func(context.Context, *lambda.Deps) error, logMsg string, tweak func(*types.PipelineConfig)) {
	t.Helper()
	d, mem, rec := slaDeps(t, "", "", tweak)
	var cfg types.PipelineConfig
	if err := json.Unmarshal([]byte(mem.Get("control", types.PipelinePK("p"), types.ConfigSK)["config"].(*ddbtypes.AttributeValueMemberS).Value), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Pipeline.ID = "q"
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	mem.Put("control", storetest.ConfigRow(types.PipelinePK("q"), string(data)))
	for _, id := range []string{"p", "q"} {
		for _, key := range []string{"2026-03-09", slaTestDate} {
			mem.Put("control", sItem("PK", types.PipelinePK(id), "SK", types.RunSK(key)))
		}
	}
	var logs bytes.Buffer
	d.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	fake := d.Store.Client.(*storetest.FakeDynamo)
	query, failed, queries := fake.QueryFn, "", map[string]int{}
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if from, ok := in.ExpressionAttributeValues[":from"].(*ddbtypes.AttributeValueMemberS); !ok || !strings.HasPrefix(from.Value, "TRIGGER#") {
			return query(ctx, in)
		}
		if !aws.ToBool(in.ConsistentRead) {
			t.Error("trigger Query is not strongly consistent")
		}
		id := strings.TrimPrefix(in.ExpressionAttributeValues[":pk"].(*ddbtypes.AttributeValueMemberS).Value, types.PipelinePK(""))
		queries[id]++
		if failed == "" || failed == id {
			failed = id
			return nil, errors.New("query failed")
		}
		return query(ctx, in)
	}

	if err := check(context.Background(), d); err != nil {
		t.Fatalf("check: %v", err)
	}

	other := map[string]string{"p": "q", "q": "p"}[failed]
	var got []string
	for _, det := range rec.details {
		got = append(got, det.PipelineID)
	}
	if !slices.Equal(got, []string{other, other}) || queries[failed] != 1 {
		t.Errorf("events for %v and %d trigger Queries for %q; want two events for %q and one Query", got, queries[failed], failed, other)
	}
	if out := logs.String(); !strings.Contains(out, `level=ERROR msg="`+logMsg+`" pipelineId=`+failed) {
		t.Errorf("want %q logged for %q; logs: %s", logMsg, failed, out)
	}
}
