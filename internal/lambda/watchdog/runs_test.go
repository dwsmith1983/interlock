package watchdog

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulerTypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"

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

// runsScheduler records in calls, in order, each schedule name it is asked to
// delete, answering with errs[name], and each PutItem or DeleteItem of the
// runsDeps store ("PutItem <SK>").
type runsScheduler struct {
	lambda.SchedulerAPI
	calls []string
	errs  map[string]error
}

func (s *runsScheduler) DeleteSchedule(_ context.Context, in *scheduler.DeleteScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error) {
	s.calls = append(s.calls, aws.ToString(in.Name))
	return &scheduler.DeleteScheduleOutput{}, s.errs[aws.ToString(in.Name)]
}

// runsDeps wires an in-memory store holding cfgs and a runsScheduler, with
// the clock at now and the log in the returned buffer.
func runsDeps(t *testing.T, now time.Time, cfgs ...types.PipelineConfig) (*lambda.Deps, *storetest.FakeDynamo, *storetest.Mem, *bytes.Buffer) {
	t.Helper()
	t.Setenv("SKIP_SCHEDULER", "")
	fake, mem := storetest.NewMem()
	for _, cfg := range cfgs {
		data, err := json.Marshal(cfg)
		if err != nil {
			t.Fatalf("marshal config: %v", err)
		}
		mem.Put("control", storetest.ConfigRow(types.PipelinePK(cfg.Pipeline.ID), string(data)))
	}
	sched, put, del := &runsScheduler{}, fake.PutItemFn, fake.DeleteItemFn
	fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		sched.calls = append(sched.calls, "PutItem "+skOf(in.Item))
		return put(ctx, in)
	}
	fake.DeleteItemFn = func(ctx context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
		sched.calls = append(sched.calls, "DeleteItem "+skOf(in.Key))
		return del(ctx, in)
	}
	s, logs := storetest.NewStore(fake), &bytes.Buffer{}
	return &lambda.Deps{Store: s, ConfigCache: store.NewConfigCache(s, time.Minute), NowFunc: func() time.Time { return now },
		Scheduler: sched, Logger: slog.New(slog.NewTextHandler(logs, nil))}, fake, mem, logs
}

// checkLaterPassChangesNothing reconciles again five minutes later, the
// default watchdog rate, so a time that moves with the clock shows as a
// rewrite.
func checkLaterPassChangesNothing(t *testing.T, d *lambda.Deps) {
	t.Helper()
	sched, later := d.Scheduler.(*runsScheduler), d.Now().Add(5*time.Minute)
	sched.calls, d.NowFunc = nil, func() time.Time { return later }
	if err := reconcileRuns(context.Background(), d); err != nil || len(sched.calls) != 0 {
		t.Errorf("later pass: err %v, calls %v, want none", err, sched.calls)
	}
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

// slaNames returns the SLA schedule names of the pipeline's run key under
// both schedule ids.
func slaNames(id, key string) []string {
	var names []string
	for _, scheduleID := range []string{"cron", "stream"} {
		names = append(names, lambda.SLAScheduleName(id, scheduleID, key, "warning"), lambda.SLAScheduleName(id, scheduleID, key, "breach"))
	}
	return names
}

// runFrom returns the run cfg's schedule gives for key.
func runFrom(t *testing.T, cfg *types.PipelineConfig, key string) types.RunRecord {
	t.Helper()
	day, err := time.Parse("2006-01-02", key[:10])
	if err != nil {
		t.Fatal(err)
	}
	runs, err := lambda.ExpectedRuns(cfg, day.AddDate(0, 0, -2), day.AddDate(0, 0, 2))
	i := slices.IndexFunc(runs, func(r types.RunRecord) bool { return r.RunKey == key })
	if err != nil || i < 0 {
		t.Fatalf("ExpectedRuns = %v, %v, want run %s", runs, err, key)
	}
	return runs[i]
}

// runTimesText formats a run's start-by, cutoff, SLA warning and SLA breach as
// day and time in UTC, "-" for one that is not set.
func runTimesText(r types.RunRecord) string {
	var texts []string
	for _, at := range []*time.Time{&r.StartBy, &r.CutoffAt, r.SLAWarningAt, r.SLABreachAt} {
		if at == nil || at.IsZero() {
			texts = append(texts, "-")
		} else {
			texts = append(texts, at.UTC().Format("02T15:04"))
		}
	}
	return strings.Join(texts, " ")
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

func hourly(c *types.PipelineConfig) { c.Schedule.Cron, c.SLA = "5 * * * *", nil }

// hourlySLA is hourly with an SLA breach at deadline (":MM") in the hour after
// the run's own, and its warning 10 minutes before.
func hourlySLA(deadline string) func(*types.PipelineConfig) {
	return func(c *types.PipelineConfig) {
		hourly(c)
		c.SLA = &types.SLAConfig{Deadline: deadline, ExpectedDuration: "10m"}
	}
}

func hourlyAtUTC14(c *types.PipelineConfig) {
	hourly(c)
	c.Schedule.Timezone = "Etc/GMT-14"
}

func zone(tz string) func(*types.PipelineConfig) {
	return func(c *types.PipelineConfig) { c.Schedule.Timezone, c.SLA.Timezone = tz, tz }
}

func excluding(dates ...string) func(*types.PipelineConfig) {
	return func(c *types.PipelineConfig) { c.Schedule.Exclude = &types.ExclusionConfig{Dates: dates} }
}

func cutoff(at string) func(*types.PipelineConfig) {
	return func(c *types.PipelineConfig) { c.Schedule.Trigger.Cutoff = at }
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
// window, that have not started, and a later pass changes nothing.
func TestReconcileRuns(t *testing.T) {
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
		{name: "an excluded date", rowCount: 8, startBy: map[string]string{"2026-03-12": "absent"}, tweak: excluding("2026-03-12")},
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
			d, _, mem, _ := runsDeps(t, cmp.Or(tt.now, runsNow), cfg)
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

			checkLaterPassChangesNothing(t, d)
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

// TestReconcileRuns_StoredRow: a stored row whose schedule changed is
// rewritten, or deleted when the schedule dropped it, after the SLA schedules
// of its run that may hold old times, dry runs included. A frozen row stays
// as it was, and a later pass changes nothing.
func TestReconcileRuns_StoredRow(t *testing.T) {
	const asScheduled = "13T06:00 13T12:00 13T09:30 13T10:00" // runsConfig's 2026-03-12
	tests := []struct {
		name         string
		now          time.Time                   // zero means runsNow
		old, tweak   func(*types.PipelineConfig) // the config the row was written from, and the one now
		key          string                      // "" means 2026-03-12
		edit         func(*types.RunRecord)      // changes the stored row by hand
		started      string                      // schedule id of a TRIGGER# row the listing returns
		startsDuring string                      // schedule id of a TRIGGER# row only the read before the change returns
		notFound     bool                        // the run has no SLA schedules
		unschedule   string                      // the only schedule id whose SLA schedules are deleted, "none" for no delete, "" for both
		want         string                      // "kept", "deleted", or the rewritten row's runTimesText
	}{
		{name: "cron hour changed", tweak: func(c *types.PipelineConfig) { c.Schedule.Cron = "0 8 * * *" }, unschedule: "stream", want: "13T08:00 13T12:00 13T09:30 13T10:00"},
		{name: "SLA deadline changed", tweak: func(c *types.PipelineConfig) { c.SLA.Deadline = "11:00" }, want: "13T06:00 13T12:00 13T10:30 13T11:00"},
		{name: "SLA removed", tweak: func(c *types.PipelineConfig) { c.SLA = nil }, want: "13T06:00 13T12:00 - -"},
		{name: "hourly SLA deadline changed, the later pass past :30", key: "2026-03-12T05", now: march(10, 5).Add(28 * time.Minute),
			old: hourlySLA(":20"), tweak: hourlySLA(":30"), want: "12T06:05 13T12:00 12T06:20 12T06:30"},
		{name: "cutoff changed", tweak: cutoff("13:00"), unschedule: "stream", want: "13T06:00 13T13:00 13T09:30 13T10:00"},
		{name: "timezone changed", tweak: zone("America/New_York"), want: "13T10:00 13T16:00 13T13:30 13T14:00"},
		{name: "period changed", tweak: func(c *types.PipelineConfig) { c.Schedule.Period = types.SchedulePeriodCurrent }, unschedule: "stream", want: "12T06:00 13T12:00 13T09:30 13T10:00"},
		{name: "start-by passed, cutoff a second ahead", key: "2026-03-09", now: march(10, 12).Add(-time.Second), tweak: cutoff("13:00"), unschedule: "stream", want: "10T06:00 10T13:00 10T09:30 10T10:00"},
		{name: "a row without times", edit: func(r *types.RunRecord) { *r = types.RunRecord{RunKey: r.RunKey} }, want: asScheduled},
		{name: "only scheduledFrom differs", edit: func(r *types.RunRecord) { r.ScheduledFrom = "old" }, unschedule: "stream", want: asScheduled},
		{name: "only start-by differs", edit: func(r *types.RunRecord) { r.StartBy = march(13, 7) }, unschedule: "stream", want: asScheduled},
		{name: "only the cutoff differs", edit: func(r *types.RunRecord) { r.CutoffAt = march(13, 13) }, unschedule: "stream", want: asScheduled},
		{name: "only the SLA warning differs", edit: func(r *types.RunRecord) { *r.SLAWarningAt = march(13, 9) }, want: asScheduled},
		{name: "only the SLA breach differs", edit: func(r *types.RunRecord) { r.SLABreachAt = nil }, want: asScheduled},

		{name: "date dropped from include", old: includeDates("2026-03-12", "2026-03-13"), tweak: includeDates("2026-03-13"), unschedule: "none", want: "deleted"},
		{name: "date newly excluded", tweak: excluding("2026-03-12"), want: "deleted"},
		{name: "cron switched to include", tweak: includeDates("2026-03-13"), want: "deleted"},
		{name: "include switched to a cron that has the date", old: includeDates("2026-03-12"), want: asScheduled},
		{name: "include switched to an hourly cron", old: includeDates("2026-03-12"), tweak: hourly, unschedule: "none", want: "deleted"},
		{name: "hourly switched to daily", old: hourly, key: "2026-03-12T05", unschedule: "none", want: "deleted"},
		{name: "a dropped date whose start-by is now", key: "2026-03-09", now: march(10, 6), tweak: excluding("2026-03-09"), want: "kept"},

		{name: "started under cron", tweak: cutoff("13:00"), started: "cron", want: "kept"},
		{name: "started under stream", tweak: cutoff("13:00"), started: "stream", want: "kept"},
		{name: "starts under cron during the pass", tweak: cutoff("13:00"), startsDuring: "cron", want: "kept"},
		{name: "a dropped date starts under stream during the pass", tweak: excluding("2026-03-12"), startsDuring: "stream", want: "kept"},
		{name: "last time is now", key: "2026-03-09", now: march(10, 12), tweak: cutoff("13:00"), want: "kept"},

		{name: "no SLA schedules to find", tweak: cutoff("13:00"), notFound: true, unschedule: "stream", want: "13T06:00 13T13:00 13T09:30 13T10:00"},
		{name: "dry run", tweak: func(c *types.PipelineConfig) { c.DryRun = true; cutoff("13:00")(c) }, unschedule: "stream", want: "13T06:00 13T13:00 13T09:30 13T10:00"},
		{name: "dry run, SLA deadline changed", tweak: func(c *types.PipelineConfig) { c.DryRun = true; c.SLA.Deadline = "11:00" }, want: "13T06:00 13T12:00 13T10:30 13T11:00"},
		{name: "a dropped date in a dry run", tweak: func(c *types.PipelineConfig) { c.DryRun = true; excluding("2026-03-12")(c) }, want: "deleted"},
		{name: "cron switched to include, same date and SLA", unschedule: "cron", want: "- 13T12:00 13T09:30 13T10:00",
			tweak: func(c *types.PipelineConfig) {
				c.Schedule.Cron, c.Schedule.Include = "", &types.InclusionConfig{Dates: []string{"2026-03-12"}}
			}},
		{name: "a row written by hand that the schedule dropped", edit: func(r *types.RunRecord) { *r = types.RunRecord{RunKey: r.RunKey} }, tweak: excluding("2026-03-12"), want: "deleted"},
		{name: "rewritten past the SLA scheduling dates", key: "2026-03-13", tweak: cutoff("13:00"), unschedule: "none", want: "14T06:00 14T13:00 14T09:30 14T10:00"},

		{name: "last day of the window", key: "2026-03-17", tweak: cutoff("13:00"), unschedule: "none", want: "18T06:00 18T13:00 18T09:30 18T10:00"},
		{name: "first day of the window", key: "2026-10-31", now: fallBackNow, old: openSinceFallBack,
			tweak: func(c *types.PipelineConfig) { openSinceFallBack(c); cutoff("23:58")(c) }, unschedule: "none", want: "- 08T04:58 - -"},
		{name: "first hour of the window at UTC+14, over the day before the window starts", key: "2026-03-02T00", now: march(10, 12).Add(30 * time.Minute),
			old: hourlyAtUTC14, tweak: hourlyAtUTC14, edit: func(r *types.RunRecord) { *r = types.RunRecord{RunKey: r.RunKey, StartBy: march(20, 0)} }, want: "01T11:05 02T22:00 - -"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, old, cfg, key := context.Background(), runsConfig("p"), runsConfig("p"), cmp.Or(tt.key, "2026-03-12")
			if tt.old != nil {
				tt.old(&old)
			}
			if tt.tweak != nil {
				tt.tweak(&cfg)
			}
			row, pk, sk := runFrom(t, &old, key), types.PipelinePK("p"), types.RunSK(key)
			if tt.edit != nil {
				tt.edit(&row)
			}
			d, fake, mem, logs := runsDeps(t, cmp.Or(tt.now, runsNow), cfg)
			sched := d.Scheduler.(*runsScheduler)
			if err := d.Store.WriteRun(ctx, "p", row); err != nil {
				t.Fatalf("WriteRun: %v", err)
			}
			before := mem.Get("control", pk, sk)
			if tt.started != "" {
				mem.Put("control", sItem("PK", pk, "SK", types.TriggerSK(tt.started, key), "status", types.TriggerStatusCompleted))
			}
			get := fake.GetItemFn
			fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				if tt.startsDuring != "" && skOf(in.Key) == types.TriggerSK(tt.startsDuring, key) {
					return &dynamodb.GetItemOutput{Item: sItem("status", types.TriggerStatusRunning)}, nil
				}
				return get(ctx, in)
			}
			if tt.notFound {
				sched.errs = map[string]error{}
				for _, name := range slaNames("p", key) {
					sched.errs[name] = &schedulerTypes.ResourceNotFoundException{}
				}
			}
			sched.calls = nil

			if err := reconcileRuns(ctx, d); err != nil {
				t.Fatalf("reconcileRuns: %v", err)
			}

			var wantCalls []string
			for _, name := range slaNames("p", key) {
				if tt.want != "kept" && (tt.unschedule == "" || strings.HasPrefix(name, "p-"+tt.unschedule+"-")) {
					wantCalls = append(wantCalls, name)
				}
			}
			after, change := mem.Get("control", pk, sk), ""
			switch tt.want {
			case "kept":
				if !reflect.DeepEqual(after, before) {
					t.Errorf("row = %v, want it as it was, %v", after, before)
				}
			case "deleted":
				change, wantCalls = "deleted", append(wantCalls, "DeleteItem "+sk)
				if after != nil {
					t.Errorf("row = %v, want it deleted", after)
				}
			default:
				change, wantCalls = "rewritten", append(wantCalls, "PutItem "+sk)
				got, scheduledFrom := storedRuns(t, d, "p")[key], runFrom(t, &cfg, key).ScheduledFrom
				if runTimesText(got) != tt.want || got.ScheduledFrom != scheduledFrom {
					t.Errorf("row = %s from %s, want %s from %s", runTimesText(got), got.ScheduledFrom, tt.want, scheduledFrom)
				}
			}
			created := func(call string) bool { return strings.HasPrefix(call, "PutItem ") && call != "PutItem "+sk }
			if got := slices.DeleteFunc(slices.Clone(sched.calls), created); !slices.Equal(got, wantCalls) {
				t.Errorf("calls = %v, want %v", got, wantCalls)
			}
			if line := "runKey=" + key + " change=" + change + "\n"; change != "" && strings.Count(logs.String(), line) != 1 {
				t.Errorf("logs = %s, want one line with %s", logs, line)
			}
			checkLaterPassChangesNothing(t, d)
		})
	}
}

// TestReconcileRuns_FailedChangeLeavesTheRow: when a run's SLA schedule
// delete, its trigger read, or the write or delete of its row fails, the row
// stays as it was and the error is returned, and the pipeline's other rows
// and the other pipelines are still reconciled.
func TestReconcileRuns_FailedChangeLeavesTheRow(t *testing.T) {
	wantErr := map[string]string{
		"a-cron-schedule":   "run 2026-03-12 left as it was: delete schedule " + lambda.SLAScheduleName("a-cron-schedule", "cron", "2026-03-12", "warning") + ": throttled",
		"b-stream-schedule": "run 2026-03-12 left as it was: delete schedule " + lambda.SLAScheduleName("b-stream-schedule", "stream", "2026-03-12", "breach") + ": throttled",
		"c-trigger":         `get trigger "c-trigger"/stream/2026-03-12: throttled`,
		"d-rewrite":         `write run row "2026-03-12" for "d-rewrite": throttled`,
		"e-delete":          `delete run row "2026-03-12" for "e-delete": throttled`,
		"f-healthy":         "",
	}
	var cfgs []types.PipelineConfig
	for id := range wantErr {
		cfg := runsConfig(id)
		cutoff("13:00")(&cfg)
		switch id {
		case "a-cron-schedule":
			cfg.SLA.Deadline = "11:00"
		case "e-delete":
			excluding("2026-03-12", "2026-03-13")(&cfg)
		}
		cfgs = append(cfgs, cfg)
	}
	ctx, throttled, old := context.Background(), errors.New("throttled"), runsConfig("p")
	d, fake, _, _ := runsDeps(t, runsNow, cfgs...)
	d.Scheduler.(*runsScheduler).errs = map[string]error{
		lambda.SLAScheduleName("a-cron-schedule", "cron", "2026-03-12", "warning"):    throttled,
		lambda.SLAScheduleName("b-stream-schedule", "stream", "2026-03-12", "breach"): throttled,
	}
	for id := range wantErr {
		for _, key := range []string{"2026-03-12", "2026-03-13"} {
			if err := d.Store.WriteRun(ctx, id, runFrom(t, &old, key)); err != nil {
				t.Fatalf("WriteRun: %v", err)
			}
		}
	}
	isRow := func(item map[string]ddbtypes.AttributeValue, id, sk string) bool {
		return reflect.DeepEqual(item["PK"], sItem("PK", types.PipelinePK(id))["PK"]) && skOf(item) == sk
	}
	get, put, del := fake.GetItemFn, fake.PutItemFn, fake.DeleteItemFn
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		if isRow(in.Key, "c-trigger", types.TriggerSK("stream", "2026-03-12")) {
			return nil, throttled
		}
		return get(ctx, in)
	}
	fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		if isRow(in.Item, "d-rewrite", types.RunSK("2026-03-12")) {
			return nil, throttled
		}
		return put(ctx, in)
	}
	fake.DeleteItemFn = func(ctx context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
		if isRow(in.Key, "e-delete", types.RunSK("2026-03-12")) {
			return nil, throttled
		}
		return del(ctx, in)
	}

	err := reconcileRuns(ctx, d)

	if err == nil || strings.Contains(err.Error(), "f-healthy") {
		t.Fatalf("reconcileRuns error = %v, want one for each failed pipeline only", err)
	}
	for id, want := range wantErr {
		cutoffs := map[string]string{"2026-03-12": "13T12:00", "2026-03-13": "14T13:00", "2026-03-14": "15T13:00"}
		switch id {
		case "e-delete":
			cutoffs["2026-03-13"] = "absent"
		case "f-healthy":
			cutoffs["2026-03-12"] = "13T13:00"
		}
		if want != "" && !strings.Contains(err.Error(), "pipeline "+id+": "+want) {
			t.Errorf("error = %v, want one for %s with %q", err, id, want)
		}
		got := storedRuns(t, d, id)
		for key, want := range cutoffs {
			cutoffAt := "absent"
			if r, ok := got[key]; ok {
				cutoffAt = r.CutoffAt.Format("02T15:04")
			}
			if cutoffAt != want {
				t.Errorf("%s run %s cutoff = %s, want %s", id, key, cutoffAt, want)
			}
		}
	}
}

// TestReconcileRuns_PipelineErrorsDoNotStopOthers: a stored key that is not a
// run date, or a failed read of the RUN# rows or of either schedule id's
// TRIGGER# rows, creates nothing for that pipeline; a failed write loses only its own run. Each error is
// returned and logged with its pipeline, and the last pipeline gets its rows.
func TestReconcileRuns_PipelineErrorsDoNotStopOthers(t *testing.T) {
	wantErr := map[string]string{"a-bad-key": `run row "2026-03-12x"`, "b-runs": "query failed",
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
