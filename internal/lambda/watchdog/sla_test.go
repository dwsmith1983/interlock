package watchdog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

const slaTestDate = "2026-03-10"

// slaRecorder records the names of the schedules created and the event types
// published, and the events in call order. While failEvents > 0, PutEvents
// fails and counts it down.
type slaRecorder struct {
	schedules  []string
	events     []string
	details    []types.InterlockEvent
	order      []string
	failEvents int
}

func (r *slaRecorder) CreateSchedule(_ context.Context, in *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	r.schedules = append(r.schedules, aws.ToString(in.Name))
	return &scheduler.CreateScheduleOutput{}, nil
}

func (r *slaRecorder) DeleteSchedule(context.Context, *scheduler.DeleteScheduleInput, ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error) {
	return &scheduler.DeleteScheduleOutput{}, nil
}

func (r *slaRecorder) PutEvents(_ context.Context, in *eventbridge.PutEventsInput, _ ...func(*eventbridge.Options)) (*eventbridge.PutEventsOutput, error) {
	if r.failEvents > 0 {
		r.failEvents--
		return nil, errors.New("put events failed")
	}
	for _, e := range in.Entries {
		var evt types.InterlockEvent
		if err := json.Unmarshal([]byte(aws.ToString(e.Detail)), &evt); err != nil {
			return nil, err
		}
		r.events = append(r.events, aws.ToString(e.DetailType))
		r.details = append(r.details, evt)
		r.order = append(r.order, aws.ToString(e.DetailType))
	}
	return &eventbridge.PutEventsOutput{}, nil
}

func sItem(kv ...string) map[string]ddbtypes.AttributeValue {
	item := map[string]ddbtypes.AttributeValue{}
	for i := 0; i < len(kv); i += 2 {
		item[kv[i]] = &ddbtypes.AttributeValueMemberS{Value: kv[i+1]}
	}
	return item
}

// slaDeps wires an in-memory store holding one sensor-triggered pipeline "p"
// with an absolute and a relative SLA, a RUN# row, an optional trigger row
// and job row for slaTestDate, and the recorder. The clock is 09:00 on
// slaTestDate, so the 09:30 warning and 10:00 breach are both ahead.
// tweak, when given, edits the config before it is stored, and a config left
// with neither a cron nor include dates gets a daily cron.
func slaDeps(t *testing.T, trigger, jobRow string, tweak ...func(*types.PipelineConfig)) (*lambda.Deps, *storetest.Mem, *slaRecorder) {
	t.Helper()
	t.Setenv("SKIP_SCHEDULER", "")
	cfg := types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "p"},
		Job:      types.JobConfig{Type: types.TriggerGlue, Config: map[string]interface{}{"jobName": "etl"}},
		Schedule: types.ScheduleConfig{Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}},
		SLA:      &types.SLAConfig{Deadline: "10:00", ExpectedDuration: "30m", MaxDuration: "1h"},
	}
	for _, f := range tweak {
		f(&cfg)
	}
	if cfg.Schedule.Cron == "" && cfg.Schedule.Include == nil {
		cfg.Schedule.Cron = "0 6 * * *"
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatalf("marshal config: %v", err)
	}
	fake, mem := storetest.NewMem()
	pk := types.PipelinePK("p")
	mem.Put("control", storetest.ConfigRow(pk, string(data)))
	mem.Put("control", runRowItem("p", cfg.Schedule.Cron, cfg.Schedule.Timezone, slaTestDate))
	if trigger != "" {
		mem.Put("control", sItem("PK", pk, "SK", types.TriggerSK("cron", slaTestDate), "status", trigger))
	}
	if jobRow != "" {
		mem.Put("joblog", sItem("PK", pk, "SK", types.JobSK("cron", slaTestDate, "1773129600000"), "event", jobRow))
	}
	s := storetest.NewStore(fake)
	rec := &slaRecorder{}
	now := time.Date(2026, 3, 10, 9, 0, 0, 0, time.UTC)
	return &lambda.Deps{
		Store:        s,
		ConfigCache:  store.NewConfigCache(s, time.Minute),
		Scheduler:    rec,
		EventBridge:  rec,
		EventBusName: "bus",
		NowFunc:      func() time.Time { return now },
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, mem, rec
}

// TestCheckSLAs: each SLA kind's warning and breach go out once per date at
// their times, unless a run of the date succeeded by the breach time
// (firstCompletedAt at or before it). The config's deadline is 10:00 with
// expectedDuration 30m, the RUN# row is written by hand (so the config's 09:30
// and 10:00 apply), and every case makes its passes, two at 10:00 unless it
// says otherwise. The watchdog creates no schedule.
func TestCheckSLAs(t *testing.T) {
	at := func(day, hour, minute, second int) time.Time {
		return time.Date(2026, 3, day, hour, minute, second, 0, time.UTC)
	}
	twice := func(t time.Time) []time.Time { return []time.Time{t, t} }
	const day = slaTestDate + "T"
	const warnHint, breachHint = "no run of this date has succeeded yet, check it before the breach time", "no run of this date succeeded by the breach time"
	excluded := func(c *types.PipelineConfig) {
		c.Schedule.Exclude = &types.ExclusionConfig{Dates: []string{slaTestDate}}
	}
	detail := func(status, hint, breachAt string) map[string]interface{} {
		return map[string]interface{}{"status": status, "source": "watchdog", "actionHint": hint,
			"breachAt": day + breachAt + "Z", "deadline": "10:00", "timezone": "UTC"}
	}
	running, completed := types.TriggerStatusRunning, types.TriggerStatusCompleted
	tests := []struct {
		name         string
		tweak        func(*types.PipelineConfig)
		row          map[string]ddbtypes.AttributeValue // replaces the hand RUN# row
		noRow        bool
		status, done string // the trigger row's status ("" for no row) and firstCompletedAt
		arrival      string // first-sensor-arrival time, if any
		failGet      string // SK whose GetItem fails
		failPut      string // SK whose first PutItem fails
		failPublish  int
		passes       []time.Time
		want         []string // "<event> <status>" in publish order
		wantDetail   map[string]interface{}
		wantLog      string
	}{
		{name: "on-time success", status: completed, done: day + "09:00:00Z"},
		{name: "before the warning", passes: twice(at(10, 9, 29, 59))},
		{name: "at the warning", passes: twice(at(10, 9, 30, 0)), want: []string{"SLA_WARNING not started"},
			wantDetail: detail("not started", warnHint, "10:00:00")},
		{name: "at the breach", status: running, want: []string{"SLA_BREACH RUNNING"},
			wantDetail: detail(running, breachHint, "10:00:00")},
		{name: "warning then breach", status: running,
			passes: []time.Time{at(10, 9, 30, 0), at(10, 9, 45, 0), at(10, 10, 0, 0), at(10, 10, 5, 0)},
			want:   []string{"SLA_WARNING RUNNING", "SLA_BREACH RUNNING"}},
		{name: "succeeded after the warning time, before the breach", status: completed, done: day + "09:40:00Z",
			passes: twice(at(10, 9, 45, 0))},
		{name: "failed date", status: types.TriggerStatusFailedFinal, want: []string{"SLA_BREACH FAILED_FINAL"}},
		{name: "not started", want: []string{"SLA_BREACH not started"}},
		{name: "completed after the breach", status: completed, done: day + "10:30:00Z",
			passes: twice(at(10, 11, 0, 0)), want: []string{"SLA_BREACH COMPLETED"}},
		{name: "succeeded at the breach time", status: completed, done: day + "10:00:00Z"},
		{name: "rerun running past the breach after an on-time success", status: running,
			done: day + "09:00:00Z", passes: twice(at(10, 11, 0, 0))},
		{name: "rerun completed after the breach after an on-time success", status: completed,
			done: day + "09:00:00Z", passes: twice(at(10, 11, 5, 0))},
		{name: "publish fails, sent on the next pass", status: running, failPublish: 1, want: []string{"SLA_BREACH RUNNING"}},
		{name: "marker read fails", failGet: types.SensorSK("sla-breach-check#" + slaTestDate),
			wantLog: `level=ERROR msg="SLA alert marker lookup failed"`},
		{name: "trigger read fails", failGet: types.TriggerSK("cron", slaTestDate),
			wantLog: `level=WARN msg="trigger lookup failed in SLA check"`},
		{name: "marker write fails, sent again on the next pass", status: running, failPut: types.SensorSK("sla-breach-check#" + slaTestDate),
			want: []string{"SLA_BREACH RUNNING", "SLA_BREACH RUNNING"}, wantLog: `level=WARN msg="failed to write SLA alert marker"`},
		{name: "firstCompletedAt does not parse", status: completed, done: "soon", want: []string{"SLA_BREACH COMPLETED"},
			wantLog: `level=WARN msg="trigger row firstCompletedAt does not parse, counted as no success"`},
		{name: "dry run, not started", tweak: dryRunHTTP},
		{name: "dry run, started", tweak: dryRunHTTP, status: running, want: []string{"SLA_BREACH RUNNING"}},
		{name: "excluded date", tweak: excluded},
		{name: "RUN# row gone", noRow: true},
		{name: "row times after the deadline moved", row: slaRow("11:30", "12:00"), status: running,
			passes: []time.Time{at(10, 11, 30, 0), at(10, 12, 0, 0)}, want: []string{"SLA_WARNING RUNNING", "SLA_BREACH RUNNING"}},
		{name: "row times after sla was removed", row: slaRow("11:30", "12:00"), tweak: func(c *types.PipelineConfig) { c.SLA = nil },
			status: running, passes: twice(at(10, 12, 0, 0)), want: []string{"SLA_BREACH RUNNING"},
			wantDetail: map[string]interface{}{"status": running, "source": "watchdog", "actionHint": breachHint, "breachAt": day + "12:00:00Z"}},
		{name: "row without SLA times", row: slaRow("", "")},
		{name: "warning without a breach", row: slaRow("09:30", ""),
			wantLog: `level=WARN msg="RUN# row has an SLA warning and no breach, no SLA alerts"`},
		{name: "warning after its breach", row: slaRow("19:00", "10:00"), passes: []time.Time{at(10, 9, 59, 0), at(10, 10, 0, 0)},
			want: []string{"SLA_BREACH not started"}},
		{name: "breach 24h ago", passes: twice(at(11, 10, 0, 0)), want: []string{"SLA_BREACH not started"}},
		{name: "breach 24h and a second ago", passes: twice(at(11, 10, 0, 1))},
		{name: "deadlineDayOffset", tweak: func(c *types.PipelineConfig) { c.SLA.Deadline, c.SLA.DeadlineDayOffset = "02:00", 1 },
			passes: []time.Time{at(11, 1, 29, 0), at(11, 2, 0, 0)}, want: []string{"SLA_BREACH not started"},
			wantDetail: map[string]interface{}{"status": "not started", "source": "watchdog", "actionHint": breachHint,
				"breachAt": "2026-03-11T02:00:00Z", "deadline": "02:00", "timezone": "UTC"}},
		{name: "both kinds", tweak: func(c *types.PipelineConfig) { c.SLA.MaxDuration = "2h" }, status: running,
			arrival: day + "06:00:00Z", passes: []time.Time{at(10, 7, 30, 0), at(10, 8, 0, 0), at(10, 9, 30, 0), at(10, 10, 0, 0)},
			want: []string{"RELATIVE_SLA_WARNING RUNNING", "RELATIVE_SLA_BREACH RUNNING", "SLA_WARNING RUNNING", "SLA_BREACH RUNNING"}},
	}
	markers := map[string]string{"SLA_WARNING": "sla-warning-check#", "SLA_BREACH": "sla-breach-check#",
		"RELATIVE_SLA_WARNING": "relative-sla-warning-check#", "RELATIVE_SLA_BREACH": "relative-sla-breach-check#"}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var tweaks []func(*types.PipelineConfig)
			if tt.tweak != nil {
				tweaks = append(tweaks, tt.tweak)
			}
			d, mem, rec := slaDeps(t, "", "", tweaks...)
			ctx, pk := context.Background(), types.PipelinePK("p")
			if tt.noRow {
				_, err := d.Store.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String("control"), Key: sItem("PK", pk, "SK", types.RunSK(slaTestDate))})
				must(t, err)
			}
			if tt.row != nil {
				mem.Put("control", tt.row)
			}
			if tt.status != "" {
				kv := []string{"PK", pk, "SK", types.TriggerSK("cron", slaTestDate), "status", tt.status}
				if tt.done != "" {
					kv = append(kv, "firstCompletedAt", tt.done)
				}
				mem.Put("control", sItem(kv...))
			}
			if tt.arrival != "" {
				must(t, d.Store.WriteSensor(ctx, "p", "first-sensor-arrival#"+slaTestDate, map[string]interface{}{"arrivedAt": tt.arrival}))
			}
			if tt.failGet != "" {
				failGet(d, tt.failGet)
			}
			if tt.failPut != "" {
				fake, put := d.Store.Client.(*storetest.FakeDynamo), d.Store.Client.(*storetest.FakeDynamo).PutItemFn
				fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
					if skOf(in.Item) == tt.failPut {
						fake.PutItemFn = put
						return nil, errors.New("throttled")
					}
					return put(ctx, in)
				}
			}
			rec.failEvents = tt.failPublish
			var logs bytes.Buffer
			d.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			passes := tt.passes
			if passes == nil {
				passes = twice(at(10, 10, 0, 0))
			}

			var now time.Time
			d.NowFunc = func() time.Time { return now }
			for _, now = range passes {
				if err := checkSLAs(ctx, d); err != nil {
					t.Fatalf("checkSLAs at %s: %v", now, err)
				}
			}

			var got, wantMarkers, gotMarkers []string
			for i, evt := range rec.details {
				got = append(got, rec.events[i]+" "+fmt.Sprint(evt.Detail["status"]))
				if evt.Date != slaTestDate || evt.Detail["source"] != "watchdog" {
					t.Errorf("%s on %q from %v, want %s from watchdog", rec.events[i], evt.Date, evt.Detail["source"], slaTestDate)
				}
				if want := "pipeline p: " + rec.events[i]; !strings.HasPrefix(rec.events[i], "RELATIVE_") && evt.Message != want {
					t.Errorf("message %q, want %q", evt.Message, want)
				}
			}
			for _, w := range tt.want {
				wantMarkers = append(wantMarkers, types.SensorSK(markers[strings.Fields(w)[0]]+slaTestDate))
			}
			for _, item := range mem.Items("control") {
				if sk := item["SK"].(*ddbtypes.AttributeValueMemberS).Value; strings.HasSuffix(sk, "-check#"+slaTestDate) {
					gotMarkers = append(gotMarkers, sk)
				}
			}
			if !slices.Equal(got, tt.want) || !slices.Equal(slices.Sorted(slices.Values(gotMarkers)), slices.Compact(slices.Sorted(slices.Values(wantMarkers)))) {
				t.Errorf("events %v with markers %v, want %v with %v", got, gotMarkers, tt.want, wantMarkers)
			}
			if tt.wantDetail != nil && (len(rec.details) == 0 || !maps.Equal(rec.details[0].Detail, tt.wantDetail)) {
				t.Errorf("events %+v, want the first with detail %v", rec.details, tt.wantDetail)
			}
			if !strings.Contains(logs.String(), tt.wantLog) {
				t.Errorf("logs = %s, want %q", logs.String(), tt.wantLog)
			}
			if len(rec.schedules) != 0 {
				t.Errorf("schedules created = %v, want none", rec.schedules)
			}
		})
	}
}

// failGet makes d's GetItem calls for sk fail.
func failGet(d *lambda.Deps, sk string) {
	fake := d.Store.Client.(*storetest.FakeDynamo)
	get := fake.GetItemFn
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		if skOf(in.Key) == sk {
			return nil, errors.New("throttled")
		}
		return get(ctx, in)
	}
}

// countRunReads counts the GetItem calls and job log queries d's store makes
// from now on.
func countRunReads(d *lambda.Deps) *int {
	n := new(int)
	fake := d.Store.Client.(*storetest.FakeDynamo)
	get, query := fake.GetItemFn, fake.QueryFn
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		*n++
		return get(ctx, in)
	}
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if aws.ToString(in.TableName) == "joblog" {
			*n++
		}
		return query(ctx, in)
	}
	return n
}

// TestRelativeSLA_DryRunReads: a dry run's date that is not due costs no read,
// and a failed trigger read sends nothing, since the date may not have started.
// maxDuration is 1h, the warning 30 minutes before the breach, and now 09:00.
func TestRelativeSLA_DryRunReads(t *testing.T) {
	for _, tt := range []struct {
		name, arrivedAt string
		wantReads       int
	}{
		{name: "before the warning", arrivedAt: "2026-03-10T08:45:00Z"},
		{name: "breached, trigger read fails", arrivedAt: "2026-03-10T07:30:00Z", wantReads: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, _, rec := slaDeps(t, "", "", dryRunHTTP)
			if err := d.Store.WriteSensor(context.Background(), "p", "first-sensor-arrival#"+slaTestDate, map[string]interface{}{"arrivedAt": tt.arrivedAt}); err != nil {
				t.Fatal(err)
			}
			failGet(d, types.TriggerSK("stream", slaTestDate))
			reads := countRunReads(d)

			if err := checkSLAs(context.Background(), d); err != nil || len(rec.events) != 0 || *reads != tt.wantReads {
				t.Errorf("checkSLAs = %v, events %v, reads %d, want neither and %d reads", err, rec.events, *reads, tt.wantReads)
			}
		})
	}
}
