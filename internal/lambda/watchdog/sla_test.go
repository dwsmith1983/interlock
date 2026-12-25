package watchdog

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulerTypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

const slaTestDate = "2026-03-10"

// slaRecorder records the schedules created (names and, in step, their
// expressions and payloads) and the event types published, and both in call
// order. While
// failEvents > 0, PutEvents fails and counts it down. With exists set,
// CreateSchedule records the name and answers as for an existing schedule;
// with createErr set, it records the name and returns createErr.
type slaRecorder struct {
	schedules  []string
	exprs      []string
	payloads   []string
	events     []string
	details    []types.InterlockEvent
	order      []string
	failEvents int
	exists     bool
	createErr  error
}

func (r *slaRecorder) CreateSchedule(_ context.Context, in *scheduler.CreateScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error) {
	r.schedules = append(r.schedules, aws.ToString(in.Name))
	r.exprs = append(r.exprs, aws.ToString(in.ScheduleExpression))
	r.payloads = append(r.payloads, aws.ToString(in.Target.Input))
	r.order = append(r.order, aws.ToString(in.Name))
	if r.exists {
		return nil, &schedulerTypes.ConflictException{Message: aws.String("schedule exists")}
	}
	if r.createErr != nil {
		return nil, r.createErr
	}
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

// slaSiteCases are the trigger and job rows both SLA checks must agree on:
// RUNNING is not finished, whatever the newest job row is (a retry's is the
// previous attempt's, a rerun's can be the exhausted run's); COMPLETED and
// FAILED_FINAL are; without a trigger row a terminal job row is.
var slaSiteCases = []struct {
	name, trigger, jobRow string
	wantWork              bool
}{
	{"RetryAfterFail", types.TriggerStatusRunning, types.JobEventFail, true},
	{"RetryAfterTimeout", types.TriggerStatusRunning, types.JobEventTimeout, true},
	{"RunningSuccess", types.TriggerStatusRunning, types.JobEventSuccess, true},
	{"RunningValidationExhausted", types.TriggerStatusRunning, types.JobEventValidationExhausted, true},
	{"RerunOfExhaustedDate", types.TriggerStatusRunning, types.JobEventInfraTriggerExhausted, true},
	{"Completed", types.TriggerStatusCompleted, types.JobEventSuccess, false},
	{"FailedFinal", types.TriggerStatusFailedFinal, types.JobEventFail, false},
	{"NoTriggerTerminalRow", "", types.JobEventInfraTriggerExhausted, false},
	{"NotStarted", "", "", true},
	{"ReleasedEvaluation", "", types.JobEventEvaluationReleased, true},
}

func TestScheduleSLAAlerts_RetryKeepsSchedules(t *testing.T) {
	for _, tt := range slaSiteCases {
		t.Run(tt.name, func(t *testing.T) {
			d, _, rec := slaDeps(t, tt.trigger, tt.jobRow)

			if err := scheduleSLAAlerts(context.Background(), d); err != nil {
				t.Fatalf("scheduleSLAAlerts: %v", err)
			}

			var want []string
			if tt.wantWork {
				want = []string{
					lambda.SLAScheduleName("p", "cron", slaTestDate, "warning"),
					lambda.SLAScheduleName("p", "cron", slaTestDate, "breach"),
				}
			}
			if !slices.Equal(rec.schedules, want) {
				t.Fatalf("schedules created = %v, want %v", rec.schedules, want)
			}
		})
	}
}

// TestScheduleSLAAlerts_PayloadDeadline pins that both alerts carry the
// pipeline's configured deadline and time zone and the breach time they mean.
func TestScheduleSLAAlerts_PayloadDeadline(t *testing.T) {
	for _, tt := range []struct{ name, timezone, deadline, want string }{
		{"UTC deadline", "", "10:00", `"deadline":"10:00","breachAt":"2026-03-10T10:00:00Z"}`},
		{"New York deadline", "America/New_York", "06:30", `"deadline":"06:30","timezone":"America/New_York","breachAt":"2026-03-10T10:30:00Z"}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
				c.SLA = &types.SLAConfig{Deadline: tt.deadline, Timezone: tt.timezone, ExpectedDuration: "30m"}
			})

			if err := scheduleSLAAlerts(context.Background(), d); err != nil {
				t.Fatalf("scheduleSLAAlerts: %v", err)
			}

			var want []string
			for _, alertType := range []string{"SLA_WARNING", "SLA_BREACH"} {
				want = append(want, `{"mode":"fire-alert","pipelineId":"p","scheduleId":"cron","date":"2026-03-10","alertType":"`+alertType+`",`+tt.want)
			}
			if !slices.Equal(rec.payloads, want) {
				t.Errorf("payloads = %v, want %v", rec.payloads, want)
			}
		})
	}
}

// TestScheduleSLAAlerts_ExistingSchedulesAreNotErrors pins that a pass over a
// run date whose warning and breach schedules exist already (a released date
// that restarts, or any later pass) attempts both, logs no error and returns nil.
func TestScheduleSLAAlerts_ExistingSchedulesAreNotErrors(t *testing.T) {
	d, _, rec := slaDeps(t, "", "")
	rec.exists = true
	var logs bytes.Buffer
	d.Logger = slog.New(slog.NewTextHandler(&logs, nil))

	if err := scheduleSLAAlerts(context.Background(), d); err != nil {
		t.Fatalf("scheduleSLAAlerts: %v", err)
	}

	want := []string{
		lambda.SLAScheduleName("p", "cron", slaTestDate, "warning"),
		lambda.SLAScheduleName("p", "cron", slaTestDate, "breach"),
	}
	if !slices.Equal(rec.schedules, want) {
		t.Fatalf("schedules attempted = %v, want %v", rec.schedules, want)
	}
	if strings.Contains(logs.String(), "level=ERROR") {
		t.Fatalf("logs = %q, want no error", logs.String())
	}
}

// TestScheduleSLAAlerts_SkipsDueWarning pins that a pass made after the
// warning time schedules only the breach: the warning has fired already (or
// is due), and a schedule with a past at() would fire it again.
func TestScheduleSLAAlerts_SkipsDueWarning(t *testing.T) {
	tests := []struct {
		name     string
		expected string // warning = 10:00 breach - expected; the clock is 09:00
		want     []string
	}{
		{name: "WarningPast", expected: "2h", want: []string{"breach"}},
		{name: "WarningNow", expected: "1h", want: []string{"breach"}},
		{name: "WarningAhead", expected: "30m", want: []string{"warning", "breach"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
				// No maxDuration: expectedDuration must stay below it, and these rows reach it.
				c.SLA.ExpectedDuration, c.SLA.MaxDuration = tt.expected, ""
			})

			if err := scheduleSLAAlerts(context.Background(), d); err != nil {
				t.Fatalf("scheduleSLAAlerts: %v", err)
			}

			var want []string
			for _, suffix := range tt.want {
				want = append(want, lambda.SLAScheduleName("p", "cron", slaTestDate, suffix))
			}
			if !slices.Equal(rec.schedules, want) {
				t.Fatalf("schedules created = %v, want %v", rec.schedules, want)
			}
		})
	}
}

// TestScheduleSLAAlerts_Lead pins that a date gets its schedules once its
// warning is at most 6h away, whatever the cadence and however far its breach
// is, and that a date that is not due yet costs no trigger or job log read.
func TestScheduleSLAAlerts_Lead(t *testing.T) {
	tests := []struct {
		name               string
		key                string // "" means slaTestDate, whose row slaDeps stores
		deadline, expected string // warning = deadline - expected; the clock is 09:00
		want               []string
	}{
		{name: "PastLead", deadline: "15:30", expected: "29m59s"},
		{name: "AtLead", deadline: "15:30", expected: "30m", want: []string{"at(2026-03-10T15:00:00)", "at(2026-03-10T15:30:00)"}},
		{name: "LongDurationPastLead", deadline: "23:30", expected: "8h29m59s"},
		{name: "LongDurationAtLead", deadline: "23:30", expected: "8h30m", want: []string{"at(2026-03-10T15:00:00)", "at(2026-03-10T23:30:00)"}},
		{name: "HourlyPastLead", key: "2026-03-10T14", deadline: ":30", expected: "29m59s"},
		{name: "HourlyAtLead", key: "2026-03-10T14", deadline: ":30", expected: "30m", want: []string{"at(2026-03-10T15:00:00)", "at(2026-03-10T15:30:00)"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
				c.SLA = &types.SLAConfig{Deadline: tt.deadline, ExpectedDuration: tt.expected}
			})
			if tt.key != "" {
				mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", types.RunSK(tt.key)))
			}
			reads := countRunReads(d)

			if err := scheduleSLAAlerts(context.Background(), d); err != nil {
				t.Fatalf("scheduleSLAAlerts: %v", err)
			}

			if !slices.Equal(rec.exprs, tt.want) {
				t.Fatalf("schedule expressions = %v, want %v", rec.exprs, tt.want)
			}
			wantReads := 0
			if tt.want != nil {
				wantReads = 2 // the trigger row, and the job log as there is none
			}
			if *reads != wantReads {
				t.Fatalf("trigger and job log reads = %d, want %d", *reads, wantReads)
			}
		})
	}
}

// TestScheduleSLAAlerts_LeadReached: a later pass schedules the date an
// earlier one left alone.
func TestScheduleSLAAlerts_LeadReached(t *testing.T) {
	d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
		c.SLA = &types.SLAConfig{Deadline: "15:30", ExpectedDuration: "29m59s"}
	})
	now := d.Now()
	d.NowFunc = func() time.Time { return now }
	pass := func(want ...string) {
		t.Helper()
		if err := scheduleSLAAlerts(context.Background(), d); err != nil {
			t.Fatalf("scheduleSLAAlerts: %v", err)
		}
		if !slices.Equal(rec.exprs, want) {
			t.Fatalf("at %s: schedule expressions = %v, want %v", now.Format(time.TimeOnly), rec.exprs, want)
		}
	}

	pass()
	now = now.Add(time.Second)
	pass("at(2026-03-10T15:00:01)", "at(2026-03-10T15:30:00)")
}

// countRunReads counts the trigger row reads (the watchdog's SLA scheduling
// makes no other GetItem call) and job log queries d's store makes from now on.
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

// TestScheduleSLAAlerts_DeadlineDayOffset pins that the breach schedule
// fires sla.deadlineDayOffset days after the execution date and is named for
// the execution date, that offset 0 keeps the deadline on the same day, and
// that the 6h lead counts from the offset day's warning.
func TestScheduleSLAAlerts_DeadlineDayOffset(t *testing.T) {
	tests := []struct {
		name      string
		offset    int
		now       time.Time
		want      []string
		wantExprs []string
	}{
		{
			name:   "Offset1",
			offset: 1,
			now:    time.Date(2026, 3, 10, 20, 0, 0, 0, time.UTC),
			want: []string{
				lambda.SLAScheduleName("p", "cron", slaTestDate, "warning"),
				lambda.SLAScheduleName("p", "cron", slaTestDate, "breach"),
			},
			wantExprs: []string{"at(2026-03-11T01:30:00)", "at(2026-03-11T02:00:00)"},
		},
		{
			name:   "Offset1PastLead",
			offset: 1,
			now:    time.Date(2026, 3, 10, 0, 5, 0, 0, time.UTC),
		},
		{
			name: "Offset0PastDeadline",
			now:  time.Date(2026, 3, 10, 3, 0, 0, 0, time.UTC),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
				c.SLA.Deadline = "02:00"
				c.SLA.DeadlineDayOffset = tt.offset
			})
			now := tt.now
			d.NowFunc = func() time.Time { return now }

			if err := scheduleSLAAlerts(context.Background(), d); err != nil {
				t.Fatalf("scheduleSLAAlerts: %v", err)
			}

			if !slices.Equal(rec.schedules, tt.want) {
				t.Fatalf("schedules created = %v, want %v", rec.schedules, tt.want)
			}
			if !slices.Equal(rec.exprs, tt.wantExprs) {
				t.Fatalf("schedule expressions = %v, want %v", rec.exprs, tt.wantExprs)
			}
		})
	}
}

// TestScheduleSLAAlerts_RunRows pins that proactive SLA schedules come from
// the pipeline's RUN# rows: one pair per due key of the deadline's cadence,
// none without a row. A key is due while its warning is at most 6h away and
// its breach ahead. Each case replaces slaDeps' row with its keys. The
// deadline is 10:00 (warning 09:30) and the clock 08:00 on slaTestDate.
// A run that finished is covered by TestScheduleSLAAlerts_RetryKeepsSchedules.
func TestScheduleSLAAlerts_RunRows(t *testing.T) {
	names := func(dates ...string) []string {
		var out []string
		for _, date := range dates {
			out = append(out, lambda.SLAScheduleName("p", "cron", date, "warning"),
				lambda.SLAScheduleName("p", "cron", date, "breach"))
		}
		return out
	}
	tests := []struct {
		name      string
		keys      []string
		now       time.Time // zero means 08:00 on slaTestDate
		tweak     func(*types.PipelineConfig)
		want      []string
		wantExprs []string
		wantNoLog string // text no ERROR line may contain
	}{
		{name: "RowForDate", keys: []string{slaTestDate}, want: names(slaTestDate),
			wantExprs: []string{"at(2026-03-10T09:30:00)", "at(2026-03-10T10:00:00)"}},
		{name: "NoRows"},
		{name: "OnlyTheDateInsideTheLead", keys: []string{slaTestDate, "2026-03-11", "2026-03-12"}, want: names(slaTestDate)},
		{name: "BreachPassed", keys: []string{"2026-03-09"}},
		{name: "HourlyDeadline", keys: []string{slaTestDate, "2026-03-10T07", "2026-03-10T08", "2026-03-10T13"}, want: names("2026-03-10T07", "2026-03-10T08"),
			wantExprs: []string{"at(2026-03-10T08:15:00)", "at(2026-03-10T08:30:00)", "at(2026-03-10T09:15:00)", "at(2026-03-10T09:30:00)"},
			tweak:     func(c *types.PipelineConfig) { c.SLA.Deadline, c.SLA.ExpectedDuration = ":30", "15m" }},
		{name: "DailyDeadlineSkipsHourlyKey", keys: []string{"2026-03-10T07"}},
		{name: "ExcludedWeekend", keys: []string{"2026-03-13T23", "2026-03-14T00"}, want: names("2026-03-13T23"),
			now: time.Date(2026, 3, 13, 22, 0, 0, 0, time.UTC),
			tweak: func(c *types.PipelineConfig) {
				c.SLA.Deadline, c.SLA.ExpectedDuration = ":30", "15m"
				c.Schedule.Exclude = &types.ExclusionConfig{Weekends: true}
			}},
		{name: "DeadlineDayOffset", keys: []string{"2026-03-09"}, want: names("2026-03-09"),
			wantExprs: []string{"at(2026-03-10T09:30:00)", "at(2026-03-10T10:00:00)"},
			tweak:     func(c *types.PipelineConfig) { c.SLA.DeadlineDayOffset = 1 }},
		{name: "NoSLA", keys: []string{slaTestDate}, tweak: func(c *types.PipelineConfig) { c.SLA = nil }},
		// A relative-only SLA has no absolute deadline to schedule.
		{name: "RelativeOnly", keys: []string{slaTestDate}, wantNoLog: "SLA calculate failed",
			tweak: func(c *types.PipelineConfig) { c.SLA = &types.SLAConfig{MaxDuration: "2h"} }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var tweaks []func(*types.PipelineConfig)
			if tt.tweak != nil {
				tweaks = append(tweaks, tt.tweak)
			}
			d, mem, rec := slaDeps(t, "", "", tweaks...)
			if _, err := d.Store.Client.DeleteItem(context.Background(), &dynamodb.DeleteItemInput{
				TableName: aws.String("control"),
				Key:       sItem("PK", types.PipelinePK("p"), "SK", types.RunSK(slaTestDate)),
			}); err != nil {
				t.Fatalf("delete default RUN# row: %v", err)
			}
			for _, key := range tt.keys {
				mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", types.RunSK(key)))
			}
			now := time.Date(2026, 3, 10, 8, 0, 0, 0, time.UTC)
			if !tt.now.IsZero() {
				now = tt.now
			}
			d.NowFunc = func() time.Time { return now }
			var logs bytes.Buffer
			d.Logger = slog.New(slog.NewTextHandler(&logs, nil))

			if err := scheduleSLAAlerts(context.Background(), d); err != nil {
				t.Fatalf("scheduleSLAAlerts: %v", err)
			}

			if !slices.Equal(rec.schedules, tt.want) {
				t.Fatalf("schedules created = %v, want %v", rec.schedules, tt.want)
			}
			if tt.wantExprs != nil && !slices.Equal(rec.exprs, tt.wantExprs) {
				t.Fatalf("schedule expressions = %v, want %v", rec.exprs, tt.wantExprs)
			}
			if tt.wantNoLog != "" && slices.ContainsFunc(strings.Split(logs.String(), "\n"), func(line string) bool {
				return strings.Contains(line, "level=ERROR") && strings.Contains(line, tt.wantNoLog)
			}) {
				t.Fatalf("logs = %q, want no ERROR line with %q", logs.String(), tt.wantNoLog)
			}
		})
	}
}

// TestScheduleSLAAlerts_CreateErrorContinues: a failed CreateSchedule is
// logged as an error, ends that date's schedules at the warning, and the
// pass moves on to the next date.
func TestScheduleSLAAlerts_CreateErrorContinues(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
		c.SLA.Deadline, c.SLA.ExpectedDuration = ":30", "15m"
	})
	for _, key := range []string{"2026-03-10T07", "2026-03-10T08"} {
		mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", types.RunSK(key)))
	}
	now := time.Date(2026, 3, 10, 8, 0, 0, 0, time.UTC)
	d.NowFunc = func() time.Time { return now }
	rec.createErr = errors.New("service unavailable")
	var logs bytes.Buffer
	d.Logger = slog.New(slog.NewTextHandler(&logs, nil))

	if err := scheduleSLAAlerts(context.Background(), d); err != nil {
		t.Fatalf("scheduleSLAAlerts: %v", err)
	}

	want := []string{
		lambda.SLAScheduleName("p", "cron", "2026-03-10T07", "warning"),
		lambda.SLAScheduleName("p", "cron", "2026-03-10T08", "warning"),
	}
	if !slices.Equal(rec.schedules, want) {
		t.Fatalf("schedules attempted = %v, want %v", rec.schedules, want)
	}
	if !slices.ContainsFunc(strings.Split(logs.String(), "\n"), func(line string) bool {
		return strings.Contains(line, "level=ERROR") && strings.Contains(line, "create SLA schedule failed")
	}) {
		t.Fatalf("logs = %q, want an error with %q", logs.String(), "create SLA schedule failed")
	}
}

// TestScheduleSLAAlerts_NilScheduler: without a Scheduler client the pass
// does nothing and returns nil.
func TestScheduleSLAAlerts_NilScheduler(t *testing.T) {
	d, _, _ := slaDeps(t, "", "")
	d.Scheduler = nil

	if err := scheduleSLAAlerts(context.Background(), d); err != nil {
		t.Fatalf("scheduleSLAAlerts: %v", err)
	}
}

func TestDetectRelativeSLABreaches_RetryKeepsBreach(t *testing.T) {
	for _, tt := range slaSiteCases {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, rec := slaDeps(t, tt.trigger, tt.jobRow)
			if err := d.Store.WriteSensor(context.Background(), "p", "first-sensor-arrival#"+slaTestDate,
				map[string]interface{}{"arrivedAt": "2026-03-10T07:00:00Z"}); err != nil {
				t.Fatalf("write arrival: %v", err)
			}

			if err := detectRelativeSLABreaches(context.Background(), d); err != nil {
				t.Fatalf("detectRelativeSLABreaches: %v", err)
			}

			var want []string
			if tt.wantWork {
				want = []string{string(types.EventRelativeSLABreach)}
			}
			if !slices.Equal(rec.events, want) {
				t.Fatalf("events published = %v, want %v", rec.events, want)
			}
			marker := mem.Get("control", types.PipelinePK("p"), types.SensorSK("relative-sla-breach-check#"+slaTestDate))
			if (marker != nil) != tt.wantWork {
				t.Fatalf("dedup marker written = %v, want %v", marker != nil, tt.wantWork)
			}
		})
	}
}

// putTriggerRow writes slaTestDate's trigger row with status and, when not
// empty, an SLA verdict.
func putTriggerRow(mem *storetest.Mem, status, verdict string) {
	kv := []string{"PK", types.PipelinePK("p"), "SK", types.TriggerSK("cron", slaTestDate), "status", status}
	if verdict != "" {
		kv = append(kv, "slaVerdict", verdict)
	}
	mem.Put("control", sItem(kv...))
}

// TestScheduleSLAAlerts_DateWithVerdict: a rerun holding the row RUNNING
// before the breach gets no schedules once the date has an SLA verdict.
func TestScheduleSLAAlerts_DateWithVerdict(t *testing.T) {
	for _, tt := range []struct {
		verdict string
		want    []string
	}{
		{verdict: string(types.EventSLAMet)},
		{verdict: string(types.EventSLABreach)},
		{want: []string{"warning", "breach"}},
	} {
		t.Run(cmp.Or(tt.verdict, "none"), func(t *testing.T) {
			d, mem, rec := slaDeps(t, "", "")
			putTriggerRow(mem, types.TriggerStatusRunning, tt.verdict)

			if err := scheduleSLAAlerts(context.Background(), d); err != nil {
				t.Fatalf("scheduleSLAAlerts: %v", err)
			}

			var want []string
			for _, suffix := range tt.want {
				want = append(want, lambda.SLAScheduleName("p", "cron", slaTestDate, suffix))
			}
			if !slices.Equal(rec.schedules, want) {
				t.Fatalf("schedules created = %v, want %v", rec.schedules, want)
			}
		})
	}
}

// TestScheduleSLAAlerts_DryRun: a run that started before the switch to dry run
// gets its schedules, and any other date of a dry run gets none. A date that
// is not due costs no read, and a failed trigger read skips the date with a
// warning.
func TestScheduleSLAAlerts_DryRun(t *testing.T) {
	both := []string{"warning", "breach"}
	for _, tt := range []struct {
		name, schedule, deadline string // of the RUNNING trigger row, if any, and the SLA
		failRead                 bool
		want                     []string
		wantReads                int
	}{
		{name: "started", schedule: "cron", deadline: "10:00", want: both, wantReads: 2},
		{name: "started under the other schedule", schedule: "stream", deadline: "10:00", want: both, wantReads: 4},
		{name: "not started", deadline: "10:00", wantReads: 2},
		{name: "not due", schedule: "cron", deadline: "16:00"},
		{name: "breach passed", schedule: "cron", deadline: "08:30"},
		{name: "trigger read fails", deadline: "10:00", failRead: true, wantReads: 2},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, rec := slaDeps(t, "", "", dryRunHTTP, func(c *types.PipelineConfig) { c.SLA.Deadline = tt.deadline })
			if tt.schedule != "" {
				mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", types.TriggerSK(tt.schedule, slaTestDate), "status", types.TriggerStatusRunning))
			}
			if tt.failRead {
				failTriggerRead(d, "stream")
			}
			reads := countRunReads(d)
			var logs bytes.Buffer
			d.Logger = slog.New(slog.NewTextHandler(&logs, nil))

			if err := scheduleSLAAlerts(context.Background(), d); err != nil {
				t.Fatalf("scheduleSLAAlerts: %v", err)
			}

			var want []string
			for _, suffix := range tt.want {
				want = append(want, lambda.SLAScheduleName("p", "cron", slaTestDate, suffix))
			}
			if !slices.Equal(rec.schedules, want) || *reads != tt.wantReads {
				t.Errorf("schedules %v with %d reads, want %v with %d", rec.schedules, *reads, want, tt.wantReads)
			}
			if warned := strings.Contains(logs.String(), "level=WARN"); warned != tt.failRead {
				t.Errorf("logs = %q, want a warning: %v", logs.String(), tt.failRead)
			}
		})
	}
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
			failTriggerRead(d, "stream")
			reads := countRunReads(d)

			if err := detectRelativeSLABreaches(context.Background(), d); err != nil || len(rec.events) != 0 || *reads != tt.wantReads {
				t.Errorf("detectRelativeSLABreaches = %v, events %v, reads %d, want neither and %d reads", err, rec.events, *reads, tt.wantReads)
			}
		})
	}
}

// failTriggerRead makes slaTestDate's trigger row read under schedule fail.
func failTriggerRead(d *lambda.Deps, schedule string) {
	fake := d.Store.Client.(*storetest.FakeDynamo)
	get := fake.GetItemFn
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		if skOf(in.Key) == types.TriggerSK(schedule, slaTestDate) {
			return nil, errors.New("throttled")
		}
		return get(ctx, in)
	}
}
