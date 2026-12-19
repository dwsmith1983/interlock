package watchdog

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// runsNow is 05:00 UTC on 2026-03-10. runsConfig's run for 03-09 starts
// by 03-10 06:00 (period previous), so it is the first one still ahead.
var runsNow = time.Date(2026, 3, 10, 5, 0, 0, 0, time.UTC)

// runsConfig is a daily 06:00 UTC pipeline on the default period
// (previous): run D starts by D+1 06:00, its SLA warning is D+1 09:30, its
// breach D+1 10:00 and its cutoff D+1 12:00.
func runsConfig(id string) types.PipelineConfig {
	return types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: id},
		Job:      types.JobConfig{Type: types.TriggerGlue, Config: map[string]interface{}{"jobName": "etl"}},
		Schedule: types.ScheduleConfig{Cron: "0 6 * * *",
			Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "12:00", CutoffDayOffset: 1}},
		SLA: &types.SLAConfig{Deadline: "10:00", DeadlineDayOffset: 1, ExpectedDuration: "30m"},
	}
}

// runsDeps wires an in-memory store holding cfgs, with the clock at now and
// the log in the returned buffer.
func runsDeps(t *testing.T, now time.Time, cfgs ...types.PipelineConfig) (*lambda.Deps, *storetest.FakeDynamo, *storetest.Mem, *bytes.Buffer) {
	t.Helper()
	fake, mem := storetest.NewMem()
	for _, cfg := range cfgs {
		data, err := json.Marshal(cfg)
		if err != nil {
			t.Fatalf("marshal config: %v", err)
		}
		mem.Put("control", storetest.ConfigRow(types.PipelinePK(cfg.Pipeline.ID), string(data)))
	}
	s, logs := storetest.NewStore(fake), &bytes.Buffer{}
	return &lambda.Deps{Store: s, ConfigCache: store.NewConfigCache(s, time.Minute), NowFunc: func() time.Time { return now },
		Logger: slog.New(slog.NewTextHandler(logs, nil))}, fake, mem, logs
}

// storedRuns returns the pipeline's RUN# rows by run key.
func storedRuns(t *testing.T, d *lambda.Deps, id string) map[string]types.RunRecord {
	t.Helper()
	runs, err := d.Store.ListRuns(context.Background(), id, "2026-01-01", "2026-12-31")
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	byKey := make(map[string]types.RunRecord, len(runs))
	for _, r := range runs {
		byKey[r.RunKey] = r
	}
	return byKey
}

func march(day, hour int) time.Time {
	return time.Date(2026, time.March, day, hour, 0, 0, 0, time.UTC)
}

// includeDates makes the pipeline run on dates only, with no start-by and a
// 12:00 cutoff on each date.
func includeDates(dates ...string) func(*types.PipelineConfig) {
	return func(c *types.PipelineConfig) {
		c.Schedule.Cron, c.SLA, c.Schedule.Trigger.CutoffDayOffset = "", nil, 0
		c.Schedule.Include = &types.InclusionConfig{Dates: dates}
	}
}

// fallBackNow is 23:30 EST on 2026-11-07, 03:30 into the next UTC date.
// openSinceFallBack is a New York include date whose cutoff, 7 days later,
// is 29 minutes ahead: the first date of the window, 8 UTC days back, with
// the 2026-11-01 clock change between.
var fallBackNow = time.Date(2026, 11, 8, 4, 30, 0, 0, time.UTC)

func openSinceFallBack(c *types.PipelineConfig) {
	includeDates("2026-10-30", "2026-10-31")(c)
	c.Schedule.Timezone, c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = "America/New_York", "23:59", 7
}

// TestReconcileRuns: rows are created only for runs still ahead, inside the
// window, that have not started, and a second pass writes nothing.
func TestReconcileRuns(t *testing.T) {
	hourly := func(c *types.PipelineConfig) { c.Schedule.Cron, c.SLA = "5 * * * *", nil }
	zone := func(tz string) func(*types.PipelineConfig) {
		return func(c *types.PipelineConfig) { c.Schedule.Timezone, c.SLA.Timezone = tz, tz }
	}
	tests := []struct {
		name     string
		now      time.Time // zero means runsNow
		tweak    func(*types.PipelineConfig)
		triggers []string
		startBy  map[string]string // run key -> its row's start-by: "" for none, "absent" for no row
		rowCount int
	}{
		{name: "daily runs still ahead, up to the window's end", rowCount: 9,
			startBy: map[string]string{"2026-03-08": "absent", "2026-03-09": "2026-03-10T06:00:00Z", "2026-03-17": "2026-03-18T06:00:00Z", "2026-03-18": "absent"}},
		{name: "period current", rowCount: 8, tweak: func(c *types.PipelineConfig) { c.Schedule.Period = types.SchedulePeriodCurrent },
			startBy: map[string]string{"2026-03-09": "absent", "2026-03-10": "2026-03-10T06:00:00Z", "2026-03-17": "2026-03-17T06:00:00Z"}},
		{name: "a run due now is not created", now: march(10, 6), rowCount: 8,
			startBy: map[string]string{"2026-03-09": "absent", "2026-03-10": "2026-03-11T06:00:00Z"}},
		{name: "a run due one second from now is created", now: march(10, 6).Add(-time.Second), rowCount: 9,
			startBy: map[string]string{"2026-03-09": "2026-03-10T06:00:00Z"}},
		{name: "an include run without schedule.time is created by its cutoff", now: march(10, 11), rowCount: 2,
			tweak:   includeDates("2026-03-09", "2026-03-10", "2026-03-17", "2026-03-18"),
			startBy: map[string]string{"2026-03-09": "absent", "2026-03-10": "", "2026-03-17": "", "2026-03-18": "absent"}},
		{name: "an include run whose cutoff is now is not created", now: march(10, 12), tweak: includeDates("2026-03-10", "2026-03-11"), rowCount: 1,
			startBy: map[string]string{"2026-03-10": "absent", "2026-03-11": ""}},
		{name: "an include date on the window's first day", now: fallBackNow, tweak: openSinceFallBack, rowCount: 1,
			startBy: map[string]string{"2026-10-30": "absent", "2026-10-31": ""}},
		{name: "an excluded date", rowCount: 8, startBy: map[string]string{"2026-03-12": "absent"},
			tweak: func(c *types.PipelineConfig) {
				c.Schedule.Exclude = &types.ExclusionConfig{Dates: []string{"2026-03-12"}}
			}},
		{name: "New York", tweak: zone("America/New_York"), rowCount: 9,
			startBy: map[string]string{"2026-03-08": "absent", "2026-03-09": "2026-03-10T10:00:00Z", "2026-03-17": "2026-03-18T10:00:00Z"}},
		{name: "hourly runs from the next due hour to the window's end", tweak: hourly, rowCount: 7*24 + 20,
			startBy: map[string]string{"2026-03-10T03": "absent", "2026-03-10T04": "2026-03-10T05:05:00Z", "2026-03-17T23": "2026-03-18T00:05:00Z", "2026-03-18T00": "absent"}},
		{name: "hourly runs at UTC-12", now: march(10, 0), tweak: func(c *types.PipelineConfig) { hourly(c); c.Schedule.Timezone = "Etc/GMT+12" }, rowCount: 8*24 + 13,
			startBy: map[string]string{"2026-03-09T10": "absent", "2026-03-09T11": "2026-03-10T00:05:00Z", "2026-03-17T23": "2026-03-18T12:05:00Z"}},
		{name: "a run with a trigger row under either schedule id", rowCount: 7,
			triggers: []string{types.TriggerSK("stream", "2026-03-12"), types.TriggerSK("cron", "2026-03-13")},
			startBy:  map[string]string{"2026-03-12": "absent", "2026-03-13": "absent", "2026-03-14": "2026-03-15T06:00:00Z"}},
		{name: "a started run on the window's first day", now: fallBackNow, tweak: openSinceFallBack,
			triggers: []string{types.TriggerSK("stream", "2026-10-31")}, startBy: map[string]string{"2026-10-31": "absent"}},
		{name: "a started hourly run", tweak: hourly, triggers: []string{types.TriggerSK("cron", "2026-03-10T06")}, rowCount: 7*24 + 19,
			startBy: map[string]string{"2026-03-10T06": "absent", "2026-03-10T07": "2026-03-10T08:05:00Z"}},
		{name: "dry run", tweak: func(c *types.PipelineConfig) { c.DryRun = true }, rowCount: 9,
			startBy: map[string]string{"2026-03-09": "2026-03-10T06:00:00Z"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cfg := context.Background(), runsConfig("p")
			if tt.tweak != nil {
				tt.tweak(&cfg)
			}
			d, fake, mem, _ := runsDeps(t, cmp.Or(tt.now, runsNow), cfg)
			for _, sk := range tt.triggers {
				mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", sk, "status", types.TriggerStatusCompleted))
			}

			if err := reconcileRuns(ctx, d); err != nil {
				t.Fatalf("reconcileRuns: %v", err)
			}

			got := storedRuns(t, d, "p")
			for key, want := range tt.startBy {
				r, ok := got[key]
				startBy := "absent"
				if ok && r.StartBy.IsZero() {
					startBy = ""
				} else if ok {
					startBy = r.StartBy.Format(time.RFC3339)
				}
				if startBy != want {
					t.Errorf("run %s start-by = %q, want %q", key, startBy, want)
				}
			}
			if len(got) != tt.rowCount {
				t.Errorf("rows = %d, want %d", len(got), tt.rowCount)
			}

			writes, put := 0, fake.PutItemFn
			fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
				writes++
				return put(ctx, in)
			}
			if err := reconcileRuns(ctx, d); err != nil || writes != 0 {
				t.Errorf("second pass: err %v, %d writes, want none", err, writes)
			}
		})
	}
}

// TestReconcileRuns_CreatedRowTimes: a created row carries every time the
// schedule gives the run and the config's scheduledFrom, and is logged.
func TestReconcileRuns_CreatedRowTimes(t *testing.T) {
	cfg := runsConfig("p")
	d, _, _, logs := runsDeps(t, runsNow, cfg)

	if err := reconcileRuns(context.Background(), d); err != nil {
		t.Fatalf("reconcileRuns: %v", err)
	}

	expected, err := lambda.ExpectedRuns(&cfg, march(9, 0), march(10, 0))
	if err != nil || len(expected) != 1 || expected[0].ScheduledFrom == "" {
		t.Fatalf("ExpectedRuns = %+v, %v, want one run with scheduledFrom", expected, err)
	}
	warning, breach := march(10, 9).Add(30*time.Minute), march(10, 10)
	want := types.RunRecord{RunKey: "2026-03-09", StartBy: march(10, 6), CutoffAt: march(10, 12),
		SLAWarningAt: &warning, SLABreachAt: &breach, ScheduledFrom: expected[0].ScheduledFrom}
	if got := storedRuns(t, d, "p")["2026-03-09"]; !reflect.DeepEqual(got, want) {
		t.Errorf("run 2026-03-09 = %+v, want %+v", got, want)
	}
	if line := `msg="run row changed" pipelineId=p runKey=2026-03-09 change=created`; strings.Count(logs.String(), line) != 1 {
		t.Errorf("logs = %s, want one line with %s", logs, line)
	}
}

// TestReconcileRuns_StoredRowLeftAlone: a row that is already there stays
// exactly as it was, whatever its times, and the runs beside it are created.
func TestReconcileRuns_StoredRowLeftAlone(t *testing.T) {
	tests := []struct {
		name, key string
		now       time.Time
		tweak     func(*types.PipelineConfig)
		attrs     []string
		rowCount  int
	}{
		{name: "other times", key: "2026-03-12", now: runsNow, rowCount: 9,
			attrs: []string{"startBy", "2026-03-13T07:00:00Z", "cutoffAt", "2026-03-13T08:00:00Z", "scheduledFrom", "old", "note", "mine"}},
		{name: "last day of the window", key: "2026-03-17", now: runsNow, rowCount: 9},
		{name: "first day of the window", key: "2026-10-31", now: fallBackNow, tweak: openSinceFallBack, rowCount: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg, pk, sk := runsConfig("p"), types.PipelinePK("p"), types.RunSK(tt.key)
			if tt.tweak != nil {
				tt.tweak(&cfg)
			}
			d, _, mem, _ := runsDeps(t, tt.now, cfg)
			item := func() map[string]ddbtypes.AttributeValue {
				return sItem(append([]string{"PK", pk, "SK", sk}, tt.attrs...)...)
			}
			mem.Put("control", item())

			if err := reconcileRuns(context.Background(), d); err != nil {
				t.Fatalf("reconcileRuns: %v", err)
			}

			if got := mem.Get("control", pk, sk); !reflect.DeepEqual(got, item()) {
				t.Errorf("row = %v, want it as it was, %v", got, item())
			}
			if n := len(storedRuns(t, d, "p")); n != tt.rowCount {
				t.Errorf("rows = %d, want %d", n, tt.rowCount)
			}
		})
	}
}

// TestReconcileRuns_PipelineErrorsDoNotStopOthers: a stored key that is not a
// run date, or a failed read of the RUN# rows or of either schedule id's
// TRIGGER# rows, creates nothing for that pipeline; a failed write loses only its own run. Each error is
// returned and logged with its pipeline, and the last pipeline gets its rows.
func TestReconcileRuns_PipelineErrorsDoNotStopOthers(t *testing.T) {
	wantErr := map[string]string{"a-bad-key": `run key "2026-03-12x"`, "b-runs": "query failed",
		"c-cron": "cron throttled", "d-stream": "stream throttled", "e-write": "write throttled"}
	wantRows := map[string]int{"a-bad-key": 1 /* the bad row */, "b-runs": 0, "c-cron": 0, "d-stream": 0, "e-write": 8, "f-healthy": 9}
	var cfgs []types.PipelineConfig
	for id := range wantRows {
		cfgs = append(cfgs, runsConfig(id))
	}
	d, fake, mem, logs := runsDeps(t, runsNow, cfgs...)
	mem.Put("control", sItem("PK", types.PipelinePK("a-bad-key"), "SK", types.RunSK("2026-03-12x")))
	failRunQuery(fake, mem, "b-runs")
	query, put := fake.QueryFn, fake.PutItemFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		pk, _ := in.ExpressionAttributeValues[":pk"].(*ddbtypes.AttributeValueMemberS)
		from, _ := in.ExpressionAttributeValues[":from"].(*ddbtypes.AttributeValueMemberS)
		for id, scheduleID := range map[string]string{"c-cron": "cron", "d-stream": "stream"} {
			if pk != nil && from != nil && pk.Value == types.PipelinePK(id) && strings.HasPrefix(from.Value, types.TriggerSK(scheduleID, "")) {
				return nil, errors.New(scheduleID + " throttled")
			}
		}
		return query(ctx, in)
	}
	fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		if reflect.DeepEqual(in.Item["PK"], sItem("PK", types.PipelinePK("e-write"))["PK"]) &&
			reflect.DeepEqual(in.Item["SK"], sItem("SK", types.RunSK("2026-03-12"))["SK"]) {
			return nil, errors.New("write throttled")
		}
		return put(ctx, in)
	}

	err := reconcileRuns(context.Background(), d)

	if err == nil || strings.Contains(err.Error(), "f-healthy") {
		t.Fatalf("reconcileRuns error = %v, want one for each failed pipeline only", err)
	}
	for id, want := range wantErr {
		if !strings.Contains(err.Error(), "pipeline "+id+": ") || !strings.Contains(err.Error(), want) {
			t.Errorf("error = %v, want it to name %s and %q", err, id, want)
		}
		if !strings.Contains(logs.String(), `level=ERROR msg="run reconciliation failed" pipelineId=`+id) {
			t.Errorf("want an ERROR line for %s; logs: %s", id, logs)
		}
	}
	rows := map[string]int{}
	for _, item := range mem.Items("control") {
		if strings.HasPrefix(skOf(item), types.RunSK("")) {
			rows[strings.TrimPrefix(item["PK"].(*ddbtypes.AttributeValueMemberS).Value, types.PipelinePK(""))]++
		}
	}
	for id, want := range wantRows {
		if rows[id] != want {
			t.Errorf("%s rows = %d, want %d", id, rows[id], want)
		}
	}
}
