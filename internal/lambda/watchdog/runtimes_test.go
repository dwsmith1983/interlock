package watchdog

import (
	"bytes"
	"cmp"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// runRow is p's RUN# item for key with the attribute pairs kv, as the
// schedule writes it (scheduledFrom set) when scheduled is true, else as
// written by hand.
func runRow(key string, scheduled bool, kv ...string) map[string]ddbtypes.AttributeValue {
	if scheduled {
		kv = append(kv, "scheduledFrom", "0123456789abcdef")
	}
	return sItem(append([]string{"PK", types.PipelinePK("p"), "SK", types.RunSK(key)}, kv...)...)
}

// failRunReads fails p's RUN# Queries that read through to when fail is set,
// and returns the log and a check that every RUN# Query of p was strongly
// consistent and that warning was logged exactly when want is set.
func failRunReads(t *testing.T, d *lambda.Deps, fail bool, to, warning string) (func(want bool), *bytes.Buffer) {
	t.Helper()
	failPK := ""
	if fail {
		failPK = types.PipelinePK("p")
	}
	reads := recordRunReads(d.Store.Client.(*storetest.FakeDynamo), failPK, types.RunSK(to))
	logs := &bytes.Buffer{}
	d.Logger = slog.New(slog.NewTextHandler(logs, nil))
	return func(want bool) {
		t.Helper()
		for _, r := range reads[types.PipelinePK("p")] {
			if !r.consistent {
				t.Errorf("RUN# Query through %s is not strongly consistent", r.to)
			}
		}
		if got := strings.Contains(logs.String(), `level=WARN msg="`+warning+`" pipelineId=p`); got != want {
			t.Errorf("warning %q logged = %v, want %v; logs: %s", warning, got, want, logs.String())
		}
	}, logs
}

// assertCutoffClose checks that rec holds one SENSOR_DEADLINE_EXPIRED for
// slaTestDate with cutoffAt wantAt, or no event when wantAt is empty.
func assertCutoffClose(t *testing.T, rec *slaRecorder, wantAt string) {
	t.Helper()
	if wantAt == "" && len(rec.events) != 0 {
		t.Fatalf("events = %v, want none", rec.events)
	}
	if wantAt != "" && (len(rec.events) != 1 || rec.events[0] != string(types.EventSensorDeadlineExpired) ||
		rec.details[0].Date != slaTestDate || rec.details[0].Detail["cutoffAt"] != wantAt) {
		t.Fatalf("events = %v with %+v, want one SENSOR_DEADLINE_EXPIRED for %s at %s", rec.events, rec.details, slaTestDate, wantAt)
	}
}

// cutoffAt14 sets a 14:00 cutoff on the run date and no SLA.
func cutoffAt14(c *types.PipelineConfig) {
	c.SLA, c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = nil, "14:00", 0
}

// TestCheckTriggerDeadlines_RowCutoff: a RUN# row the schedule wrote closes
// its run at its own cutoffAt, later or earlier than the config's 14:00, and
// a zero cutoffAt there means no cutoff. A row written by hand closes at the
// config's cutoff.
func TestCheckTriggerDeadlines_RowCutoff(t *testing.T) {
	at := func(hour, minute int) time.Time { return time.Date(2026, 3, 10, hour, minute, 0, 0, time.UTC) }
	later, earlier := []string{"cutoffAt", "2026-03-10T16:00:00Z"}, []string{"cutoffAt", "2026-03-10T12:00:00Z"}
	tests := []struct {
		name   string
		row    map[string]ddbtypes.AttributeValue
		now    time.Time
		wantAt string // cutoffAt of the SENSOR_DEADLINE_EXPIRED; empty means none
	}{
		{"row later, before it", runRow(slaTestDate, true, later...), at(15, 0), ""},
		{"row later, past it", runRow(slaTestDate, true, later...), at(16, 5), "2026-03-10T16:00:00Z"},
		{"row earlier, past it", runRow(slaTestDate, true, earlier...), at(13, 0), "2026-03-10T12:00:00Z"},
		{"row with no cutoff", runRow(slaTestDate, true), at(14, 5), ""},
		{"hand row, before the config cutoff", runRow(slaTestDate, false, earlier...), at(13, 0), ""},
		{"hand row, past the config cutoff", runRow(slaTestDate, false, earlier...), at(14, 5), "2026-03-10T14:00:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, rec := slaDeps(t, "", "", cutoffAt14)
			mem.Put("control", tt.row)
			d.NowFunc = func() time.Time { return tt.now }

			if err := checkTriggerDeadlines(context.Background(), d); err != nil {
				t.Fatalf("checkTriggerDeadlines: %v", err)
			}

			assertCutoffClose(t, rec, tt.wantAt)
		})
	}
}

// TestCheckTriggerDeadlines_FrozenRowKeepsCutoff: a run whose RUN# row froze
// with its times passed keeps its 14:00 cutoff after the config moves it to
// 18:00, so a full pass at 15:00 closes it at 14:00 and leaves the row as it is.
// The alert shows the config's cutoff text beside the run's own cutoffAt.
func TestCheckTriggerDeadlines_FrozenRowKeepsCutoff(t *testing.T) {
	old := func(c *types.PipelineConfig) {
		cutoffAt14(c)
		c.Schedule.Cron, c.Schedule.Period = "0 8 * * *", types.SchedulePeriodCurrent
	}
	oldCfg := types.PipelineConfig{Schedule: types.ScheduleConfig{Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists}}}
	old(&oldCfg)
	d, _, rec := slaDeps(t, "", "", old, func(c *types.PipelineConfig) { c.Schedule.Trigger.Cutoff = "18:00" })
	now := time.Date(2026, 3, 10, 15, 0, 0, 0, time.UTC)
	d.NowFunc, d.Store.Now = func() time.Time { return now }, func() time.Time { return now }
	ctx := context.Background()
	runs, err := lambda.ExpectedRuns(&oldCfg, now.Truncate(24*time.Hour), now)
	if err != nil || len(runs) != 1 || runs[0].RunKey != slaTestDate {
		t.Fatalf("expected runs = %+v, %v; want one for %s", runs, err, slaTestDate)
	}
	must(t, d.Store.WriteRun(ctx, "p", runs[0]))

	if err := HandleWatchdog(ctx, d); err != nil {
		t.Fatalf("HandleWatchdog: %v", err)
	}

	if got := published(rec, types.EventSensorDeadlineExpired, "p"); len(got) != 1 || got[0].Date != slaTestDate ||
		got[0].Detail["cutoffAt"] != "2026-03-10T14:00:00Z" || got[0].Detail["cutoff"] != "18:00" {
		t.Errorf("SENSOR_DEADLINE_EXPIRED = %+v, want one for %s with cutoffAt 14:00 and cutoff 18:00", got, slaTestDate)
	}
	if stored, err := d.Store.ListRunsConsistent(ctx, "p", slaTestDate, slaTestDate); err != nil || len(stored) != 1 || stored[0] != runs[0] {
		t.Errorf("stored rows = %+v, %v; want %+v", stored, err, runs[0])
	}
}

// TestReconcile_RowCutoff: sensor reconciliation closes a date at its RUN#
// row's cutoff, recording that time in the close log, and starts it before
// then. A date with no row, a row written by hand, and every date of a
// pipeline whose RUN# read fails or holds a row that does not read take the
// config's 14:00 cutoff, so self-heal goes on, and the failed read is logged
// as a warning.
func TestReconcile_RowCutoff(t *testing.T) {
	at := func(hour, minute int) time.Time { return time.Date(2026, 3, 10, hour, minute, 0, 0, time.UTC) }
	later, earlier := runRow(slaTestDate, true, "cutoffAt", "2026-03-10T16:00:00Z"), runRow(slaTestDate, true, "cutoffAt", "2026-03-10T12:00:00Z")
	tests := []struct {
		name     string
		row      map[string]ddbtypes.AttributeValue // nil deletes the RUN# row
		failRead bool
		now      time.Time
		wantSFN  int
		wantAt   string // cutoffAt of the SENSOR_DEADLINE_EXPIRED; empty means none
		wantWarn bool
	}{
		{name: "row later, before it", row: later, now: at(15, 0), wantSFN: 1},
		{name: "row earlier, past it", row: earlier, now: at(13, 0), wantAt: "2026-03-10T12:00:00Z"},
		{name: "hand row", row: runRow(slaTestDate, false, "cutoffAt", "2026-03-10T12:00:00Z"), now: at(13, 0), wantSFN: 1},
		{name: "no row, before the config cutoff", now: at(13, 0), wantSFN: 1},
		{name: "no row, past the config cutoff", now: at(14, 30), wantAt: "2026-03-10T14:00:00Z"},
		{name: "RUN# read fails, past the config cutoff", row: later, failRead: true, now: at(14, 30), wantAt: "2026-03-10T14:00:00Z", wantWarn: true},
		{name: "RUN# read fails, before the config cutoff", row: earlier, failRead: true, now: at(13, 0), wantSFN: 1, wantWarn: true},
		{name: "bad row", row: runRow(slaTestDate, true, "cutoffAt", "16:00"), now: at(14, 30), wantAt: "2026-03-10T14:00:00Z", wantWarn: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, rec := slaDeps(t, "", "", cutoffAt14)
			if tt.row == nil {
				must(t, d.Store.DeleteRun(context.Background(), "p", slaTestDate))
			} else {
				mem.Put("control", tt.row)
			}
			putSensor(t, mem, "p", "upstream", map[string]interface{}{"date": slaTestDate})
			sfnFake := &countingSFN{}
			d.SFNClient, d.NowFunc = sfnFake, func() time.Time { return tt.now }
			check, logs := failRunReads(t, d, tt.failRead, slaTestDate, "RUN# read failed in sensor reconciliation, cutoffs from the config")

			if err := reconcileSensorTriggers(context.Background(), d); err != nil {
				t.Fatalf("reconcileSensorTriggers: %v", err)
			}

			if sfnFake.calls != tt.wantSFN {
				t.Errorf("StartExecution calls = %d, want %d", sfnFake.calls, tt.wantSFN)
			}
			if tt.wantSFN == 0 {
				assertCutoffClose(t, rec, tt.wantAt)
			}
			if tt.wantAt != "" && !strings.Contains(logs.String(), `msg="run date closed at its cutoff" pipelineId=p schedule=cron date=2026-03-10 cutoffAt=`+tt.wantAt) {
				t.Errorf("close log lacks cutoffAt %s; logs: %s", tt.wantAt, logs.String())
			}
			check(tt.wantWarn)
		})
	}
}

// TestDetectMissedInclusionSchedules_RowStartBy: an include date whose RUN#
// row has a startBy alerts from that startBy, a row written by hand included.
// A date with no row, a row with no startBy, and every date of a pipeline
// whose RUN# read fails or holds a row that does not read take schedule.time,
// 10:00 UTC, and the failed read is logged as a warning. A date with a
// trigger row stays silent.
func TestDetectMissedInclusionSchedules_RowStartBy(t *testing.T) {
	const date = "2026-03-31"
	at := func(hour, minute int) time.Time { return time.Date(2026, 3, 31, hour, minute, 0, 0, time.UTC) }
	noon, early := runRow(date, true, "startBy", "2026-03-31T12:00:00Z"), runRow(date, true, "startBy", "2026-03-31T08:00:00Z")
	noStartBy := runRow(date, true, "cutoffAt", "2026-04-01T00:00:00Z")
	tests := []struct {
		name     string
		date     string // the listed date; empty means date
		row      map[string]ddbtypes.AttributeValue
		trigger  bool
		failRead bool
		now      time.Time
		want     bool
		wantWarn bool
	}{
		{name: "row later, before it", row: noon, now: at(11, 0)},
		{name: "row later, past it", row: noon, now: at(12, 5), want: true},
		{name: "row earlier, past it", row: early, now: at(9, 0), want: true},
		{name: "row earlier, started", row: early, trigger: true, now: at(9, 0)},
		{name: "hand row later, before it", row: runRow(date, false, "startBy", "2026-03-31T12:00:00Z"), now: at(11, 0)},
		{name: "hand row earlier, past it", row: runRow(date, false, "startBy", "2026-03-31T08:00:00Z"), now: at(9, 0), want: true},
		{name: "no row, before the time", now: at(9, 0)},
		{name: "no row, past the time", now: at(11, 0), want: true},
		{name: "row with no startBy, before the time", row: noStartBy, now: at(9, 0)},
		{name: "row with no startBy, past the time", row: noStartBy, now: at(11, 0), want: true},
		{name: "past date, row ahead", date: "2026-03-30", row: runRow("2026-03-30", true, "startBy", "2026-04-01T00:00:00Z"), now: at(9, 0)},
		{name: "RUN# read fails, before the time", row: early, failRead: true, now: at(9, 0), wantWarn: true},
		{name: "RUN# read fails, past the time", row: noon, failRead: true, now: at(11, 0), want: true, wantWarn: true},
		{name: "bad row, past the time", row: runRow(date, true, "startBy", "08:00"), now: at(11, 0), want: true, wantWarn: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			listed := cmp.Or(tt.date, date)
			d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
				c.SLA, c.Schedule.Time, c.Schedule.Include = nil, "10:00", &types.InclusionConfig{Dates: []string{listed}}
			})
			if tt.row != nil {
				mem.Put("control", tt.row)
			}
			if tt.trigger {
				mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", types.TriggerSK("stream", date), "status", types.TriggerStatusRunning))
			}
			d.NowFunc = func() time.Time { return tt.now }
			check, _ := failRunReads(t, d, tt.failRead, listed, "RUN# read failed in inclusion start-by check, start-bys from the config")

			if err := detectMissedInclusionSchedules(context.Background(), d); err != nil {
				t.Fatalf("detectMissedInclusionSchedules: %v", err)
			}

			want := 0
			if tt.want {
				want = 1
			}
			if got := len(published(rec, types.EventIrregularScheduleMissed, "p")); got != want || len(rec.events) != want {
				t.Errorf("events = %v, want %d IRREGULAR_SCHEDULE_MISSED", rec.events, want)
			}
			check(tt.wantWarn)
		})
	}
}

// slaRow is p's RUN# row for slaTestDate as the schedule writes it, with the
// SLA warning and breach at the given times ("HH:MM" or "HH:MM:SS") on that
// date (none when empty).
func slaRow(warning, breach string) map[string]ddbtypes.AttributeValue {
	var kv []string
	if warning != "" {
		kv = append(kv, "slaWarningAt", slaTestDate+"T"+withSeconds(warning)+"Z")
	}
	if breach != "" {
		kv = append(kv, "slaBreachAt", slaTestDate+"T"+withSeconds(breach)+"Z")
	}
	return runRow(slaTestDate, true, kv...)
}

// withSeconds is clock as "HH:MM:SS".
func withSeconds(clock string) string {
	if len(clock) == len("15:04") {
		return clock + ":00"
	}
	return clock
}

// TestDeadlineAlerts_CalculateErrorNextRow: a row written by hand whose
// config does not calculate (a time zone the config cache would reject) logs
// the error at ERROR and gets nothing, and the pipeline's next row, which the
// schedule wrote, still gets its breach at its own time with the same config.
func TestDeadlineAlerts_CalculateErrorNextRow(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "")
	mem.Put("control", runRow("2026-03-09", true, "slaBreachAt", "2026-03-10T08:00:00Z"))
	var logs bytes.Buffer
	d.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	configs, err := d.ConfigCache.GetAll(context.Background())
	must(t, err)
	cfg := configs["p"]
	cfg.SLA.Timezone = "Nowhere/City"

	must(t, deadlineAlerts(context.Background(), d, "p", cfg, d.Now()))

	if len(rec.details) != 1 || rec.events[0] != string(types.EventSLABreach) || rec.details[0].Date != "2026-03-09" {
		t.Errorf("events %v for %+v, want one SLA_BREACH for 2026-03-09", rec.events, rec.details)
	}
	if !strings.Contains(logs.String(), `level=ERROR msg="SLA calculate failed" pipelineId=p date=2026-03-10`) {
		t.Errorf("logs = %s, want the calculate error for %s", logs.String(), slaTestDate)
	}
}

// TestCheckSLAs_RunReadFails: p's RUN# read failing returns its error, and p
// still gets its relative breach while q, with no sla in its config, gets the
// breach its row holds.
func TestCheckSLAs_RunReadFails(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "")
	addPipelineCopy(t, mem, "q", func(c *types.PipelineConfig) { c.SLA = nil })
	mem.Put("control", sItem("PK", types.PipelinePK("q"), "SK", types.RunSK(slaTestDate), "scheduledFrom", "0123456789abcdef",
		"slaWarningAt", "2026-03-10T08:30:00Z", "slaBreachAt", "2026-03-10T09:00:00Z"))
	must(t, d.Store.WriteSensor(context.Background(), "p", "first-sensor-arrival#"+slaTestDate, map[string]interface{}{"arrivedAt": "2026-03-10T08:00:00Z"}))
	recordRunReads(d.Store.Client.(*storetest.FakeDynamo), types.PipelinePK("p"), types.RunSK("2026-03-12"))

	err := checkSLAs(context.Background(), d)

	if err == nil || !strings.Contains(err.Error(), "query failed") {
		t.Errorf("err = %v, want p's failed read", err)
	}
	if p, q := published(rec, types.EventRelativeSLABreach, "p"), published(rec, types.EventSLABreach, "q"); len(rec.events) != 2 || len(p) != 1 || len(q) != 1 {
		t.Errorf("events = %v, want p's RELATIVE_SLA_BREACH and q's SLA_BREACH", rec.events)
	}
}
