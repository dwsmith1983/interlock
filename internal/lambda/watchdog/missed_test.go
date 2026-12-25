package watchdog

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/schedule"
	"github.com/dwsmith1983/interlock/pkg/types"
	"github.com/dwsmith1983/interlock/pkg/validation"
)

// TestDetectMissedSchedules: one SCHEDULE_MISSED per RUN# key past its row's
// startBy unless the job started, the run finished, or the key was alerted.
// A row with no startBy (frozen by its passed cutoff or a trigger row) is
// checked at the start-by the schedule gives its key, and a key the schedule
// does not expect is logged and skipped. Cron 0 8 * * * in UTC,
// schedule.period current and one RUN# row for slaTestDate unless a case
// says otherwise.
func TestDetectMissedSchedules(t *testing.T) {
	at := func(day, hour, minute int) time.Time { return time.Date(2026, 3, day, hour, minute, 0, 0, time.UTC) }
	previous := func(c *types.PipelineConfig) { c.Schedule.Period = types.SchedulePeriodPrevious }
	const notExpected = `level=WARN msg="RUN# row has no startBy and the schedule expects no run for its key, no start-by check" pipelineId=p runKey=2026-03-14`
	tests := []struct {
		name      string
		cron, tz  string
		keys      []string // nil means slaTestDate
		startBy   string   // each row's startBy, or "" for the cron's first fire in the key's period
		noStartBy bool     // each row has no startBy and a cutoffAt of 07:00 on its date
		now       time.Time
		trigger   string // status of the cron trigger row for each key; "" means no row
		startedAt string
		marked    bool // the key's alert marker is already there
		tweak     func(*types.PipelineConfig)
		want      map[string]string // date -> startBy of each SCHEDULE_MISSED
		wantLog   string
	}{
		{name: "not started after start-by", now: at(10, 8, 5), want: map[string]string{slaTestDate: "2026-03-10T08:00:00Z"}},
		{name: "already alerted", now: at(10, 8, 5), marked: true},
		{name: "evaluating, job not started", now: at(10, 8, 5), trigger: types.TriggerStatusRunning,
			want: map[string]string{slaTestDate: "2026-03-10T08:00:00Z"}},
		{name: "job started", now: at(10, 8, 5), trigger: types.TriggerStatusRunning, startedAt: "2026-03-10T07:30:00Z"},
		{name: "completed", now: at(10, 8, 5), trigger: types.TriggerStatusCompleted},
		{name: "failed final", now: at(10, 8, 5), trigger: types.TriggerStatusFailedFinal},
		{name: "exhausted launch", now: at(10, 8, 5), trigger: types.TriggerStatusFailedFinal, startedAt: "2026-03-10T07:30:00Z"},
		{name: "before start-by", now: at(10, 7, 55)},
		{name: "no RUN# row", keys: []string{}, now: at(10, 8, 5)},
		{name: "weekday cron, Saturday row", cron: "0 8 * * 1-5", keys: []string{"2026-03-14"}, now: at(14, 9, 0)},
		{name: "Tokyo", cron: "0 1 * * *", tz: "Asia/Tokyo", keys: []string{"2026-03-11"}, now: at(10, 16, 5),
			want: map[string]string{"2026-03-11": "2026-03-10T16:00:00Z"}},
		{name: "hourly key", cron: "5 * * * *", keys: []string{"2026-03-10T10"}, now: at(10, 10, 6),
			want: map[string]string{"2026-03-10T10": "2026-03-10T10:05:00Z"}},
		{name: "two keys", keys: []string{"2026-03-09", slaTestDate}, now: at(10, 8, 5),
			want: map[string]string{"2026-03-09": "2026-03-09T08:00:00Z", slaTestDate: "2026-03-10T08:00:00Z"}},
		{name: "excluded date", keys: []string{"2026-03-14"}, now: at(14, 9, 0),
			tweak: func(c *types.PipelineConfig) { c.Schedule.Exclude = &types.ExclusionConfig{Weekends: true} }},
		{name: "dry run", now: at(10, 8, 5), tweak: dryRunHTTP},
		{name: "previous period, before the next day's start-by", startBy: "2026-03-11T08:00:00Z", now: at(10, 8, 5), tweak: previous},
		{name: "previous period, past the next day's start-by", startBy: "2026-03-11T08:00:00Z", now: at(11, 8, 5), tweak: previous,
			want: map[string]string{slaTestDate: "2026-03-11T08:00:00Z"}},
		{name: "no startBy, past start-by", noStartBy: true, now: at(10, 8, 5), want: map[string]string{slaTestDate: "2026-03-10T08:00:00Z"}},
		{name: "no startBy, before start-by", noStartBy: true, now: at(10, 7, 55)},
		{name: "no startBy, previous period, before the next day's start-by", noStartBy: true, now: at(10, 8, 5), tweak: previous},
		{name: "no startBy, previous period, past the next day's start-by", noStartBy: true, now: at(11, 8, 5), tweak: previous, want: map[string]string{slaTestDate: "2026-03-11T08:00:00Z"}},
		{name: "no startBy, evaluating, job not started", noStartBy: true, now: at(10, 8, 5), trigger: types.TriggerStatusRunning, want: map[string]string{slaTestDate: "2026-03-10T08:00:00Z"}},
		{name: "no startBy, job started", noStartBy: true, now: at(11, 8, 5), tweak: previous, trigger: types.TriggerStatusRunning, startedAt: "2026-03-10T07:30:00Z"},
		{name: "no startBy, key not expected", cron: "0 8 * * 1-5", keys: []string{"2026-03-14"}, noStartBy: true, now: at(16, 9, 0), wantLog: notExpected},
		{name: "no startBy, previous period, key not expected", cron: "0 8 * * 1-5", keys: []string{"2026-03-14"}, noStartBy: true, now: at(16, 9, 0), tweak: previous, wantLog: notExpected},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cron := cmp.Or(tt.cron, "0 8 * * *")
			keys := tt.keys
			if keys == nil {
				keys = []string{slaTestDate}
			}
			d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
				c.Schedule.Cron, c.Schedule.Timezone, c.Schedule.Period, c.SLA = cron, tt.tz, types.SchedulePeriodCurrent, nil
				if tt.tweak != nil {
					tt.tweak(c)
				}
			})
			ctx, pk := context.Background(), types.PipelinePK("p")
			d.Store.Now = func() time.Time { return tt.now }
			if _, err := d.Store.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
				TableName: aws.String("control"), Key: sItem("PK", pk, "SK", types.RunSK(slaTestDate)),
			}); err != nil {
				t.Fatalf("delete default RUN# row: %v", err)
			}
			for _, key := range keys {
				row := runRowItem("p", cron, tt.tz, key)
				if tt.startBy != "" {
					row["startBy"] = &ddbtypes.AttributeValueMemberS{Value: tt.startBy}
				}
				if tt.noStartBy {
					row = sItem("PK", pk, "SK", types.RunSK(key), "cutoffAt", key+"T07:00:00Z")
				}
				mem.Put("control", row)
				if tt.trigger != "" {
					mem.Put("control", sItem("PK", pk, "SK", types.TriggerSK("cron", key), "status", tt.trigger, "startedAt", tt.startedAt))
				}
				if tt.marked {
					if err := d.Store.WriteSensor(ctx, "p", "schedule-missed-check#"+key, map[string]interface{}{"alerted": "true"}); err != nil {
						t.Fatalf("write marker: %v", err)
					}
				}
			}
			d.NowFunc = func() time.Time { return tt.now }
			var logs bytes.Buffer
			d.Logger = slog.New(slog.NewTextHandler(&logs, nil))

			if err := detectMissedSchedules(ctx, d); err != nil {
				t.Fatalf("detectMissedSchedules: %v", err)
			}
			if !strings.Contains(logs.String(), tt.wantLog) {
				t.Errorf("logs = %s, want %q", logs.String(), tt.wantLog)
			}

			got := map[string]string{}
			for i, evt := range rec.details {
				startBy, _ := evt.Detail["startBy"].(string)
				got[evt.Date] = startBy
				want := map[string]interface{}{"source": "watchdog", "cron": cron, "startBy": startBy,
					"actionHint": "start-by time passed and the job has not started; the SLA is at risk"}
				if rec.events[i] != string(types.EventScheduleMissed) || evt.ScheduleID != "cron" || !maps.Equal(evt.Detail, want) {
					t.Errorf("event %d = %s on %q with %v, want SCHEDULE_MISSED on cron with %v", i, rec.events[i], evt.ScheduleID, evt.Detail, want)
				}
			}
			if len(rec.details) != len(tt.want) || !maps.Equal(got, tt.want) {
				t.Fatalf("SCHEDULE_MISSED date -> startBy = %v (%d events), want %v", got, len(rec.details), tt.want)
			}
			for _, key := range keys {
				marker := mem.Get("control", pk, types.SensorSK("schedule-missed-check#"+key))
				if _, alerted := tt.want[key]; (marker != nil) != (tt.marked || alerted) {
					t.Errorf("marker for %s present = %v, want %v", key, marker != nil, tt.marked || alerted)
				}
				if marker == nil {
					continue
				}
				wantTTL := fmt.Sprintf("%d", tt.now.Add(validation.MaxPostRunWatchWindow+24*time.Hour).Unix())
				if ttl, ok := marker["ttl"].(*ddbtypes.AttributeValueMemberN); !ok || ttl.Value != wantTTL {
					t.Errorf("marker for %s ttl = %v, want %s", key, marker["ttl"], wantTTL)
				}
			}
		})
	}
}

// runRowItem is pipeline id's RUN# row for key, with startBy at the first
// fire of cron (in tz) in the key's period, as schedule.period current puts
// it, or without one when the cron does not fire in that period.
func runRowItem(id, cron, tz, key string) map[string]ddbtypes.AttributeValue {
	row := sItem("PK", types.PipelinePK(id), "SK", types.RunSK(key))
	if fire, ok, _ := schedule.StartByTime(cron, key, schedule.ResolveTimezone(tz)); ok {
		row["startBy"] = &ddbtypes.AttributeValueMemberS{Value: fire.Format(time.RFC3339)}
	}
	return row
}

// TestCutoffBeforeStartBy_ClosesDate: under schedule.period previous a cutoff
// on the run date (12:00, start-by 08:00 the next day) closes the date first,
// and a closed date gets no SCHEDULE_MISSED.
func TestCutoffBeforeStartBy_ClosesDate(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
		c.Schedule.Cron, c.Schedule.Period, c.SLA = "0 8 * * *", types.SchedulePeriodPrevious, nil
		c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = "12:00", 0
	})
	ctx, pk := context.Background(), types.PipelinePK("p")
	mem.Put("control", sItem("PK", pk, "SK", types.RunSK(slaTestDate), "startBy", "2026-03-11T08:00:00Z", "cutoffAt", slaTestDate+"T12:00:00Z"))
	now := time.Date(2026, 3, 10, 12, 5, 0, 0, time.UTC)
	d.Store.Now = func() time.Time { return now }
	d.NowFunc = func() time.Time { return now }

	errCutoff := checkTriggerDeadlines(ctx, d)
	now = time.Date(2026, 3, 11, 8, 5, 0, 0, time.UTC)
	if err := errors.Join(errCutoff, detectMissedSchedules(ctx, d)); err != nil {
		t.Fatalf("checks: %v", err)
	}

	tr := mem.Get("control", pk, types.TriggerSK("cron", slaTestDate))
	if status, _ := tr["status"].(*ddbtypes.AttributeValueMemberS); status == nil || status.Value != types.TriggerStatusFailedFinal {
		t.Errorf("trigger row = %v, want FAILED_FINAL", tr)
	}
	if want := []string{string(types.EventSensorDeadlineExpired)}; !slices.Equal(rec.events, want) {
		t.Fatalf("events = %v, want %v", rec.events, want)
	}
}

// TestDetectMissedSchedules_PublishFailureRetries: no marker after a failed publish, so the next pass alerts.
func TestDetectMissedSchedules_PublishFailureRetries(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.Schedule.Cron, c.SLA = "0 8 * * *", nil })
	sk := types.SensorSK("schedule-missed-check#" + slaTestDate)
	rec.failEvents = 1
	for pass, want := range []int{0, 1} {
		if err := detectMissedSchedules(context.Background(), d); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if marked := mem.Get("control", types.PipelinePK("p"), sk) != nil; len(rec.events) != want || marked != (want == 1) {
			t.Fatalf("pass %d: events %v, marker %v; want %d events and marker %v", pass, rec.events, marked, want, want == 1)
		}
	}
}

// TestDetectMissedInclusionSchedules_PublishFailureRetries: no marker after a
// failed publish, so the next pass alerts, and the pass after adds nothing.
func TestDetectMissedInclusionSchedules_PublishFailureRetries(t *testing.T) {
	d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
		c.SLA, c.Schedule.Include = nil, &types.InclusionConfig{Dates: []string{"2026-03-05", "2026-03-15"}}
	})
	ctx := context.Background()
	rec.failEvents = 1
	for pass, want := range []int{0, 1, 1} {
		if err := detectMissedInclusionSchedules(ctx, d); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		marker, err := d.Store.GetSensorData(ctx, "p", "irregular-missed-check#2026-03-05")
		if err != nil {
			t.Fatal(err)
		}
		if marked := marker != nil; len(rec.events) != want || marked != (want == 1) ||
			(want == 1 && rec.events[0] != string(types.EventIrregularScheduleMissed)) {
			t.Fatalf("pass %d: events %v, marker %v; want %d IRREGULAR_SCHEDULE_MISSED and marker %v", pass, rec.events, marked, want, want == 1)
		}
	}
}

// TestDetectMissedInclusionSchedules_EveningBeforeThenMissed: a pass on the
// evening before the date in New York neither alerts nor marks the date, so
// the pass once the date's time has passed still alerts.
func TestDetectMissedInclusionSchedules_EveningBeforeThenMissed(t *testing.T) {
	d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
		c.SLA, c.Schedule.Time, c.Schedule.Timezone = nil, "09:00", "America/New_York"
		c.Schedule.Include = &types.InclusionConfig{Dates: []string{"2026-03-31"}}
	})
	ctx := context.Background()
	now := time.Date(2026, 3, 31, 0, 0, 0, 0, time.UTC)
	d.NowFunc = func() time.Time { return now }
	for pass, at := range []time.Time{now, time.Date(2026, 3, 31, 13, 30, 0, 0, time.UTC)} {
		now = at
		if err := detectMissedInclusionSchedules(ctx, d); err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		marker, err := d.Store.GetSensorData(ctx, "p", "irregular-missed-check#2026-03-31")
		if err != nil {
			t.Fatal(err)
		}
		if marked := marker != nil; len(rec.events) != pass || marked != (pass == 1) {
			t.Fatalf("pass %d at %s: events %v, marker %v; want %d events and marker %v", pass, at.Format(time.RFC3339), rec.events, marked, pass, pass == 1)
		}
	}
}

// TestDetectMissedInclusionSchedules: one IRREGULAR_SCHEDULE_MISSED per past
// inclusion date from the last 8 days (the newest three) with no trigger row
// and no marker, newest first, each followed by its marker. The clock is
// 09:00 on slaTestDate unless a case says otherwise. ScheduleTime holds
// schedule.time back on the date itself until that time in schedule.timezone.
func TestDetectMissedInclusionSchedules(t *testing.T) {
	type row struct {
		name    string
		dates   []string // schedule.include.dates; nil means no include
		trigger string   // date of a COMPLETED trigger row
		marked  string   // date whose marker is already there
		exclude []string // schedule.exclude.dates
		dryRun  bool
		tm, tz  string // schedule.time and schedule.timezone
		now     time.Time
		want    []string // dates alerted, in order
	}
	run := func(t *testing.T, tt row) {
		d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) {
			c.SLA, c.Schedule.Time, c.Schedule.Timezone = nil, tt.tm, tt.tz
			if tt.dates != nil {
				c.Schedule.Include = &types.InclusionConfig{Dates: tt.dates}
			}
			if tt.exclude != nil {
				c.Schedule.Exclude = &types.ExclusionConfig{Dates: tt.exclude}
			}
			if tt.dryRun {
				c.DryRun, c.Job.Type, c.Job.Config = true, types.TriggerHTTP, httpJobConfig
			}
		})
		ctx := context.Background()
		if !tt.now.IsZero() {
			d.NowFunc = func() time.Time { return tt.now }
		}
		if tt.trigger != "" {
			mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", types.TriggerSK("stream", tt.trigger), "status", types.TriggerStatusCompleted))
		}
		if tt.marked != "" {
			if err := d.Store.WriteSensor(ctx, "p", "irregular-missed-check#"+tt.marked, map[string]interface{}{"alerted": "true"}); err != nil {
				t.Fatalf("write marker: %v", err)
			}
		}

		if err := detectMissedInclusionSchedules(ctx, d); err != nil {
			t.Fatalf("detectMissedInclusionSchedules: %v", err)
		}

		var got []string
		for i, evt := range rec.details {
			got = append(got, evt.Date)
			want := map[string]interface{}{"source": "watchdog",
				"actionHint": "inclusion date " + evt.Date + " expected to have a trigger \u2014 none found"}
			if rec.events[i] != string(types.EventIrregularScheduleMissed) || evt.PipelineID != "p" ||
				evt.Message != "missed inclusion schedule for p on "+evt.Date || !maps.Equal(evt.Detail, want) {
				t.Errorf("event %d = %s for %q, %q with %v; want IRREGULAR_SCHEDULE_MISSED for p with %v", i, rec.events[i], evt.PipelineID, evt.Message, evt.Detail, want)
			}
		}
		if !slices.Equal(got, tt.want) {
			t.Fatalf("alerted dates = %v, want %v", got, tt.want)
		}
		for _, date := range tt.dates {
			marker, err := d.Store.GetSensorData(ctx, "p", "irregular-missed-check#"+date)
			if err != nil {
				t.Fatal(err)
			}
			wantMarker := date == tt.marked || slices.Contains(tt.want, date)
			if (marker != nil) != wantMarker || (marker != nil && marker["alerted"] != "true") {
				t.Errorf("marker for %s = %v, want present %v with alerted true", date, marker, wantMarker)
			}
		}
	}

	tests := []row{
		{name: "no include"},
		{name: "trigger exists", dates: []string{"2026-03-05", "2026-03-15"}, trigger: "2026-03-05"},
		{name: "trigger missing", dates: []string{"2026-03-05", "2026-03-15"}, want: []string{"2026-03-05"}},
		{name: "already alerted", dates: []string{"2026-03-05", "2026-03-15"}, marked: "2026-03-05"},
		{name: "all future", dates: []string{"2026-03-15", "2026-06-15", "2026-09-15"}},
		{name: "two missed", dates: []string{"2026-03-05", "2026-03-08", "2026-03-15"}, want: []string{"2026-03-08", "2026-03-05"}},
		{name: "newest three only", dates: []string{"2026-03-01", "2026-03-02", "2026-03-03", "2026-03-04", "2026-03-05", "2026-03-06"},
			want: []string{"2026-03-06", "2026-03-05", "2026-03-04"}},
		{name: "dry run", dates: []string{"2026-03-05", "2026-03-15"}, dryRun: true},
		// The check looks back 8 days from slaTestDate (2026-03-10).
		{name: "older than the lookback", dates: []string{"2026-03-01", "2026-03-15"}},
		{name: "oldest day in the lookback", dates: []string{"2026-03-02", "2026-03-15"}, want: []string{"2026-03-02"}},
		// Exclusions apply to each inclusion date, not to the pass's own date.
		{name: "excluded inclusion date", dates: []string{"2026-11-27", "2026-11-29"}, exclude: []string{"2026-11-29"},
			now: time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC), want: []string{"2026-11-27"}},
		{name: "pass on an excluded day", dates: []string{"2026-11-27", "2026-11-29"}, exclude: []string{"2026-11-29"},
			now: time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC), want: []string{"2026-11-27"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { run(t, tt) })
	}

	t.Run("ScheduleTime", func(t *testing.T) {
		at := func(hour, minute int) time.Time { return time.Date(2026, 3, 31, hour, minute, 0, 0, time.UTC) }
		end := []string{"2026-03-31"}
		tests := []row{
			{name: "before the time", tm: "10:00", now: at(8, 0)},
			{name: "past the time", tm: "10:00", now: at(11, 0), want: end},
			{name: "Tokyo, past the time", tm: "10:00", tz: "Asia/Tokyo", now: at(1, 30), want: end},
			{name: "New York, before the time", tm: "10:00", tz: "America/New_York", now: at(13, 30)},
			// 22:00 on the date in New York is already the next day in UTC.
			{name: "New York evening, before the time", tm: "23:30", tz: "America/New_York", now: time.Date(2026, 4, 1, 2, 0, 0, 0, time.UTC)},
			{name: "no time", now: at(0, 5), want: end},
			// New York is UTC-4 here, so 00:00Z is 20:00 the evening before.
			{name: "New York, the evening before", tm: "09:00", tz: "America/New_York", now: at(0, 0)},
			{name: "New York, the evening before, no time", tz: "America/New_York", now: at(0, 0)},
			{name: "New York, on the date past the time", tm: "09:00", tz: "America/New_York", now: at(13, 30), want: end},
			{name: "Tokyo, date begun before UTC midnight", tz: "Asia/Tokyo", now: time.Date(2026, 3, 30, 15, 30, 0, 0, time.UTC), want: end},
		}
		for _, tt := range tests {
			tt.dates = end
			t.Run(tt.name, func(t *testing.T) { run(t, tt) })
		}
	})

	// 02:30 does not exist on 2026-03-08 in New York: it falls at 03:00 EDT (07:00Z).
	t.Run("ScheduleTime in the gap", func(t *testing.T) {
		at := func(hour, minute int) time.Time { return time.Date(2026, 3, 8, hour, minute, 0, 0, time.UTC) }
		gap := []string{"2026-03-08"}
		tests := []row{
			{name: "01:45 EST, before the gap's end", now: at(6, 45)},
			{name: "03:00 EDT, the gap's end", now: at(7, 0), want: gap},
		}
		for _, tt := range tests {
			tt.dates, tt.tm, tt.tz = gap, "02:30", "America/New_York"
			t.Run(tt.name, func(t *testing.T) { run(t, tt) })
		}
	})
}

// TestDetectMissedSchedules_SeesStaleClose: in a full pass the stale check
// closes today's run, RUNNING since 07:00 with its job not started, before
// the start-by check reads the trigger rows, so the date gets SFN_TIMEOUT and
// no SCHEDULE_MISSED.
func TestDetectMissedSchedules_SeesStaleClose(t *testing.T) {
	d, _, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.Schedule.Cron, c.SLA = "0 8 * * *", nil })
	ctx, now := context.Background(), d.Now()
	d.Store.Now = func() time.Time { return now.Add(-2 * time.Hour) }
	if _, err := d.Store.AcquireTriggerLock(ctx, "p", "cron", slaTestDate, time.Hour); err != nil {
		t.Fatalf("lock: %v", err)
	}
	d.Store.Now = func() time.Time { return now }

	if err := HandleWatchdog(ctx, d); err != nil {
		t.Fatalf("HandleWatchdog: %v", err)
	}

	if want := []string{string(types.EventSFNTimeout)}; !slices.Equal(rec.events, want) {
		t.Fatalf("events = %v, want %v", rec.events, want)
	}
}

// TestDetectMissedSchedules_Reread: before SCHEDULE_MISSED the trigger row is
// read again by key. A job that started after the check's Query gets no
// alert, and a failed read is logged and sends nothing.
func TestDetectMissedSchedules_Reread(t *testing.T) {
	sk := types.TriggerSK("cron", slaTestDate)
	for _, tt := range []struct {
		name    string
		fail    bool
		wantLog string
	}{
		{name: "started after the Query"},
		{name: "read fails", fail: true, wantLog: `level=ERROR msg="trigger re-read failed in start-by check" pipelineId=p date=` + slaTestDate},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.Schedule.Cron, c.SLA = "0 8 * * *", nil })
			var logs bytes.Buffer
			d.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			fake := d.Store.Client.(*storetest.FakeDynamo)
			query, get := fake.QueryFn, fake.GetItemFn
			fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
				out, err := query(ctx, in)
				if from, ok := in.ExpressionAttributeValues[":from"].(*ddbtypes.AttributeValueMemberS); ok && !tt.fail && strings.HasPrefix(from.Value, types.TriggerSK("cron", "")) {
					mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", sk, "status", types.TriggerStatusRunning, "startedAt", "2026-03-10T08:50:00Z"))
				}
				return out, err
			}
			fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				if tt.fail && in.Key["SK"].(*ddbtypes.AttributeValueMemberS).Value == sk {
					return nil, errors.New("get failed")
				}
				return get(ctx, in)
			}

			if err := detectMissedSchedules(context.Background(), d); err != nil {
				t.Fatalf("detectMissedSchedules: %v", err)
			}

			if len(rec.events) != 0 || !strings.Contains(logs.String(), tt.wantLog) {
				t.Fatalf("events = %v, want none and %q logged; logs: %s", rec.events, tt.wantLog, logs.String())
			}
		})
	}
}

// TestDetectMissedSchedules_TriggerQueryFails: a failed trigger Query is
// logged and ends the start-by check for that pipeline only.
func TestDetectMissedSchedules_TriggerQueryFails(t *testing.T) {
	triggerQueryFails(t, detectMissedSchedules, "trigger lookup failed in start-by check",
		func(c *types.PipelineConfig) { c.Schedule.Cron, c.SLA = "0 8 * * *", nil })
}
