package watchdog

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestOverdue: a RUNNING trigger row, for slaTestDate unless a case names
// another date, started at 06:00 with overdueAfter 45m, under slaDeps' config
// (deadline 10:00, maxDuration 1h) as each case edits it. Each pass runs at its clock time and wants the
// running count of RUN_OVERDUE given for it. A run no SLA watches alerts once
// per startedAt, and one under a live SLA never does.
func TestOverdue(t *testing.T) {
	const startedAt = slaTestDate + "T06:00:00Z"
	started := []string{"startedAt", startedAt, "overdueAfter", "2700"}
	verdict := append([]string{"slaVerdict", string(types.EventSLAMet)}, started...)
	noSLA := func(c *types.PipelineConfig) { c.SLA = nil }
	noRelative := func(c *types.PipelineConfig) { c.SLA.MaxDuration = "" }
	tests := []struct {
		name        string
		pipeline    string   // the trigger row's, p when ""
		date        string   // the trigger row's, slaTestDate when ""
		row         []string // the trigger row's attribute pairs past status and live
		tweak       func(*types.PipelineConfig)
		runRow      map[string]ddbtypes.AttributeValue // p's RUN# row for slaTestDate, slaDeps' when nil
		marker      string                             // startedAt of a marker present before the pass
		change      func(context.Context, *lambda.Deps) error
		failGet     string // SK whose first GetItem fails
		failPublish bool
		passes      []string
		want        []int
		wantLog     string
		wantMarker  string
	}{
		{name: "AlertsOnceAfterVerdict", row: verdict, passes: []string{"07:00", "07:05"}, want: []int{1, 1}, wantMarker: startedAt},
		{name: "NotBeforeOverdueAt", row: verdict, passes: []string{"06:44:59", "06:45:00"}, want: []int{0, 1}},
		{name: "RerunAlertsAgain", row: verdict, marker: slaTestDate + "T03:00:00Z", passes: []string{"07:00"}, want: []int{1}, wantMarker: startedAt},
		{name: "WatchedByDeadlineNoAlert", row: started, tweak: noRelative, runRow: runRow(slaTestDate, false),
			passes: []string{"14:00"}, want: []int{0}},
		{name: "WatchedByRowDeadlineNoAlert", row: started, tweak: noSLA, runRow: slaRow("09:30", "10:00"), passes: []string{"14:00"}, want: []int{0}},
		// The row the schedule wrote holds no SLA times, and it wins over the config.
		{name: "ScheduledRowWithoutTimesAlerts", row: started, tweak: noRelative, runRow: runRow(slaTestDate, true),
			passes: []string{"07:00"}, want: []int{1}},
		{name: "WatchedByRelativeNoAlert", row: started, tweak: func(c *types.PipelineConfig) { c.SLA.Deadline = "" },
			passes: []string{"14:00"}, want: []int{0}},
		{name: "RelativeRemovedAlerts", row: started, tweak: noSLA, passes: []string{"07:00"}, want: []int{1}},
		{name: "NoOverdueAfterNoAlert", row: []string{"startedAt", startedAt}, tweak: noSLA, passes: []string{"20:00"}, want: []int{0}},
		{name: "ZeroOverdueAfterNoAlert", row: []string{"startedAt", startedAt, "overdueAfter", "0"}, tweak: noSLA, passes: []string{"20:00"}, want: []int{0}},
		{name: "OverdueAfterTooLarge", row: []string{"startedAt", startedAt, "overdueAfter", strconv.Itoa(maxOverdueAfter + 1)}, tweak: noSLA,
			passes: []string{"20:00"}, want: []int{0}, wantLog: `level=WARN msg="trigger row overdueAfter above the bound, row skipped"`},
		{name: "StartedAtDoesNotParse", row: []string{"startedAt", "yesterday", "overdueAfter", "2700"}, tweak: noSLA,
			passes: []string{"20:00"}, want: []int{0}, wantLog: `level=WARN msg="trigger row startedAt does not parse, row skipped"`},
		{name: "MalformedDate", date: "2026-03-1x", row: started, tweak: noSLA, passes: []string{"07:00"}, want: []int{0},
			wantLog: `level=WARN msg="skipping trigger with a malformed date"`},
		{name: "HourlyRun", date: slaTestDate + "T05", row: started, tweak: noSLA, passes: []string{"07:00", "07:05"}, want: []int{1, 1},
			wantMarker: startedAt},
		{name: "NoStartedAtNoAlert", row: []string{"overdueAfter", "2700"}, tweak: noSLA, passes: []string{"20:00"}, want: []int{0}},
		{name: "FinishedSinceIndexRead", row: started, tweak: noSLA, passes: []string{"07:00"}, want: []int{0},
			change: func(ctx context.Context, d *lambda.Deps) error {
				return d.Store.MarkTriggerCompleted(ctx, "p", "cron", slaTestDate, d.Now())
			}},
		{name: "StartedAtChangedSinceIndexRead", row: started, tweak: noSLA, passes: []string{"07:00"}, want: []int{0},
			change: func(ctx context.Context, d *lambda.Deps) error {
				return d.Store.MarkTriggerStarted(ctx, "p", "cron", slaTestDate, time.Date(2026, 3, 10, 6, 5, 0, 0, time.UTC), "", 0)
			}},
		{name: "ExcludedDate", row: started, passes: []string{"07:00"}, want: []int{0}, tweak: func(c *types.PipelineConfig) {
			c.SLA, c.Schedule.Exclude = nil, &types.ExclusionConfig{Dates: []string{slaTestDate}}
		}},
		// A run that started is a real run (lambda.IsDryRun).
		{name: "DryRun", row: started, tweak: func(c *types.PipelineConfig) { noSLA(c); dryRunHTTP(c) }, passes: []string{"07:00"}, want: []int{1}},
		{name: "NoConfig", pipeline: "q", row: started, tweak: noSLA, passes: []string{"07:00"}, want: []int{0}},
		{name: "PublishFailsNoMarker", row: started, tweak: noSLA, failPublish: true, passes: []string{"07:00", "07:05"}, want: []int{0, 1}},
		{name: "RunRowReadFails", row: started, tweak: noSLA, failGet: types.RunSK(slaTestDate), passes: []string{"07:00", "07:05"},
			want: []int{0, 1}, wantLog: "throttled"},
		{name: "MarkerReadFails", row: started, tweak: noSLA, failGet: types.SensorSK("run-overdue#" + slaTestDate), passes: []string{"07:00", "07:05"},
			want: []int{0, 1}, wantLog: "throttled"},
		{name: "TriggerReadFails", row: started, tweak: noSLA, failGet: types.TriggerSK("cron", slaTestDate), passes: []string{"07:00", "07:05"},
			want: []int{0, 1}, wantLog: "throttled"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.tweak == nil {
				tt.tweak = func(*types.PipelineConfig) {}
			}
			d, mem, rec := slaDeps(t, "", "", tt.tweak)
			ctx := context.Background()
			date := cmp.Or(tt.date, slaTestDate)
			key := "run-overdue#" + date
			row := sItem(append([]string{"PK", types.PipelinePK(cmp.Or(tt.pipeline, "p")), "SK", types.TriggerSK("cron", date),
				"status", types.TriggerStatusRunning, types.LiveAttr, types.LiveRunning}, tt.row...)...)
			if v, ok := row["overdueAfter"].(*ddbtypes.AttributeValueMemberS); ok {
				row["overdueAfter"] = &ddbtypes.AttributeValueMemberN{Value: v.Value}
			}
			mem.Put("control", row)
			if tt.runRow != nil {
				mem.Put("control", tt.runRow)
			}
			if tt.marker != "" {
				must(t, d.Store.WriteSensor(ctx, "p", key, map[string]interface{}{"startedAt": tt.marker}))
			}
			fake := d.Store.Client.(*storetest.FakeDynamo)
			memQuery, memGet, failed := fake.QueryFn, fake.GetItemFn, false
			fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
				out, err := memQuery(ctx, in)
				if tt.change != nil && storetest.LiveValue(in) == types.LiveRunning {
					must(t, tt.change(ctx, d))
				}
				return out, err
			}
			fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				if skOf(in.Key) == tt.failGet && !failed {
					failed = true
					return nil, errors.New("throttled")
				}
				return memGet(ctx, in)
			}
			if tt.failPublish {
				rec.failEvents = 1
			}
			logs := &bytes.Buffer{}
			d.Logger = slog.New(slog.NewTextHandler(logs, nil))
			var now time.Time
			d.NowFunc = func() time.Time { return now }

			for i, at := range tt.passes {
				var err error
				now, err = time.Parse(time.RFC3339, slaTestDate+"T"+withSeconds(at)+"Z")
				must(t, err)
				must(t, detectOverdueRuns(ctx, d))
				if got := published(rec, types.EventRunOverdue, "p"); len(got) != tt.want[i] || len(rec.events) != tt.want[i] {
					t.Fatalf("pass at %s: events %v, want %d RUN_OVERDUE", at, rec.events, tt.want[i])
				}
				if tt.failPublish && i == 0 {
					if data, err := d.Store.GetSensorData(ctx, "p", key); err != nil || data != nil {
						t.Fatalf("marker %v (%v) after a failed publish, want none", data, err)
					}
				}
			}
			want := map[string]interface{}{"source": "watchdog", "startedAt": startedAt, "overdueAfter": "45m0s",
				"overdueAt": slaTestDate + "T06:45:00Z", "status": types.TriggerStatusRunning,
				"actionHint": "run is past its expected runtime and no SLA is watching it"}
			for _, evt := range rec.details {
				if !maps.Equal(evt.Detail, want) || evt.Date != date || evt.ScheduleID != "cron" {
					t.Errorf("event %+v, want detail %v on cron/%s", evt, want, date)
				}
			}
			if tt.wantMarker != "" {
				data, err := d.Store.GetSensorData(ctx, "p", key)
				if err != nil || data["startedAt"] != tt.wantMarker {
					t.Errorf("marker %v (%v), want startedAt %s", data, err, tt.wantMarker)
				}
			}
			if !strings.Contains(logs.String(), tt.wantLog) {
				t.Errorf("logs lack %q: %s", tt.wantLog, logs.String())
			}
		})
	}
}
