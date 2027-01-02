package watchdog

import (
	"context"
	"testing"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestRolloverAt: the first later run whose start-by falls after the
// problem's firstSeen (after) and at or before now. An empty want is no
// rollover.
func TestRolloverAt(t *testing.T) {
	const daily, hourly, current, ny = "0 8 * * *", "0 * * * *", types.SchedulePeriodCurrent, "America/New_York"
	dailyCur, dailyPrev := types.ScheduleConfig{Cron: daily, Period: current}, types.ScheduleConfig{Cron: daily}
	hourlyCur, hourlyNY := types.ScheduleConfig{Cron: hourly, Period: current}, types.ScheduleConfig{Cron: hourly, Period: current, Timezone: ny}
	noWeekends := types.ScheduleConfig{Cron: daily, Period: current, Exclude: &types.ExclusionConfig{Weekends: true}}
	skips := types.ScheduleConfig{Cron: daily, Period: current, Exclude: &types.ExclusionConfig{
		Dates: []string{"2026-03-11"}, Skip: []types.DateRange{{From: "2026-03-12", To: "2026-03-12"}}}}
	includes := func(clock, tz string, dates ...string) types.ScheduleConfig {
		return types.ScheduleConfig{Time: clock, Timezone: tz, Include: &types.InclusionConfig{Dates: dates}}
	}
	for _, tt := range []struct {
		name                           string
		sched                          types.ScheduleConfig
		date, after, now, want, wantAt string
		wantErr                        bool
	}{
		{"daily current, a minute before the next start-by", dailyCur, "2026-03-10", "2026-03-10T08:05:00Z", "2026-03-11T07:59:00Z", "", "", false},
		{"daily current, at the next start-by", dailyCur, "2026-03-10", "2026-03-10T08:05:00Z", "2026-03-11T08:00:00Z", "2026-03-11", "2026-03-11T08:00:00Z", false},
		{"daily previous", dailyPrev, "2026-03-10", "2026-03-11T08:05:00Z", "2026-03-12T08:00:00Z", "2026-03-11", "2026-03-12T08:00:00Z", false},
		{"daily previous, the key's period ended before firstSeen", dailyPrev, "2026-03-01", "2026-03-11T05:00:00Z", "2026-03-11T08:00:00Z", "2026-03-10", "2026-03-11T08:00:00Z", false},
		{"walk starts 8 days before now", types.ScheduleConfig{Cron: "0 8 1 * *", Period: current}, "2026-02-01", "2026-02-01T09:00:00Z", "2026-03-20T00:00:00Z", "", "", false},
		{"own start-by after firstSeen", dailyPrev, "2026-03-10", "2026-03-10T20:00:00Z", "2026-03-11T09:00:00Z", "", "", false},
		{"a start-by before firstSeen, then the next", dailyCur, "2026-03-10", "2026-03-11T09:00:00Z", "2026-03-12T08:00:00Z", "2026-03-12", "2026-03-12T08:00:00Z", false},
		{"a start-by equal to firstSeen", dailyCur, "2026-03-10", "2026-03-11T08:00:00Z", "2026-03-11T08:00:00Z", "", "", false},
		{"old date first seen today", dailyCur, "2026-03-01", "2026-03-10T12:00:00Z", "2026-03-11T08:00:00Z", "2026-03-11", "2026-03-11T08:00:00Z", false},
		{"hourly", hourlyCur, "2026-03-10T05", "2026-03-10T05:05:00Z", "2026-03-10T06:00:00Z", "2026-03-10T06", "2026-03-10T06:00:00Z", false},
		{"hourly into the next day", hourlyCur, "2026-03-10T23", "2026-03-10T23:05:00Z", "2026-03-11T00:00:00Z", "2026-03-11T00", "2026-03-11T00:00:00Z", false},
		{"hourly, fall-back hour repeats", hourlyNY, "2026-11-01T01", "2026-11-01T05:05:00Z", "2026-11-01T06:59:00Z", "", "", false},
		{"hourly, after the fall-back hour", hourlyNY, "2026-11-01T01", "2026-11-01T05:05:00Z", "2026-11-01T07:00:00Z", "2026-11-01T02", "2026-11-01T07:00:00Z", false},
		{"hourly, spring-forward hour missing", hourlyNY, "2026-03-08T01", "2026-03-08T06:05:00Z", "2026-03-08T07:00:00Z", "2026-03-08T03", "2026-03-08T07:00:00Z", false},
		{"weekend excluded, Friday waits for Monday", noWeekends, "2026-03-13", "2026-03-13T08:05:00Z", "2026-03-16T07:59:00Z", "", "", false},
		{"weekend excluded, Monday start-by", noWeekends, "2026-03-13", "2026-03-13T08:05:00Z", "2026-03-16T08:00:00Z", "2026-03-16", "2026-03-16T08:00:00Z", false},
		{"excluded dates and calendar skipped", skips, "2026-03-10", "2026-03-10T08:05:00Z", "2026-03-13T08:00:00Z", "2026-03-13", "2026-03-13T08:00:00Z", false},
		{"include dates with a time", includes("09:00", "", "2026-03-10", "2026-03-12"), "2026-03-10", "2026-03-10T09:05:00Z", "2026-03-12T09:00:00Z", "2026-03-12", "2026-03-12T09:00:00Z", false},
		{"include dates, local midnight", includes("", ny, "2026-03-10", "2026-03-12"), "2026-03-10", "2026-03-10T09:05:00Z", "2026-03-12T04:00:00Z", "2026-03-12", "2026-03-12T04:00:00Z", false},
		{"last include date", includes("09:00", "", "2026-03-10"), "2026-03-10", "2026-03-10T09:05:00Z", "2026-06-01T00:00:00Z", "", "", false},
		{"weekly, six days on", types.ScheduleConfig{Cron: "0 8 * * 1", Period: current}, "2026-03-09", "2026-03-09T08:05:00Z", "2026-03-15T08:00:00Z", "", "", false},
		{"daily problem on an hourly cron, same day", hourlyCur, "2026-03-10", "2026-03-10T08:05:00Z", "2026-03-10T23:59:00Z", "", "", false},
		{"daily problem first seen a day later on an hourly cron", hourlyCur, "2026-03-10", "2026-03-11T07:05:00Z", "2026-03-11T08:00:00Z", "", "", false},
		{"daily problem first seen a day later, the next day's first run", hourlyCur, "2026-03-10", "2026-03-11T07:05:00Z", "2026-03-12T00:00:00Z", "2026-03-12T00", "2026-03-12T00:00:00Z", false},
		{"daily problem on an hourly cron, next day", hourlyCur, "2026-03-10", "2026-03-10T08:05:00Z", "2026-03-11T00:00:00Z", "2026-03-11T00", "2026-03-11T00:00:00Z", false},
		{"hourly problem on a daily cron", dailyCur, "2026-03-10T05", "2026-03-10T05:05:00Z", "2026-03-11T08:00:00Z", "2026-03-11", "2026-03-11T08:00:00Z", false},
		{"invalid timezone", types.ScheduleConfig{Cron: daily, Timezone: "Mars/Olympus"}, "2026-03-10", "2026-03-10T08:05:00Z", "2026-03-12T08:00:00Z", "", "", true},
		{"invalid cron", types.ScheduleConfig{Cron: "0 25 * * *"}, "2026-03-10", "2026-03-10T08:05:00Z", "2026-03-12T08:00:00Z", "", "", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			key, at, err := rolloverAt(&types.PipelineConfig{Schedule: tt.sched}, tt.date, mustTime(t, tt.after), mustTime(t, tt.now))
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, want one: %v", err, tt.wantErr)
			}
			gotAt := ""
			if !at.IsZero() {
				gotAt = at.UTC().Format(time.RFC3339)
			}
			if key != tt.want || gotAt != tt.wantAt {
				t.Errorf("rolloverAt = %q at %q, want %q at %q", key, gotAt, tt.want, tt.wantAt)
			}
		})
	}
}

// TestRolledOver_RunRowProblem: a RUN# row problem never rolls over, even
// past a later run's start-by.
func TestRolledOver_RunRowProblem(t *testing.T) {
	d := &lambda.Deps{NowFunc: func() time.Time { return mustTime(t, "2026-03-12T08:00:00Z") }}
	cfg := &types.PipelineConfig{Schedule: types.ScheduleConfig{Cron: "0 8 * * *", Period: types.SchedulePeriodCurrent}}
	p := store.Problem{PipelineID: "p", Date: "2026-03-10", Type: "WATCHDOG_DEGRADED", RunKey: "2026-03-10x", FirstSeen: "2026-03-10T09:00:00Z"}
	if key, _, ok := rolledOver(context.Background(), d, cfg, p); ok || key != "" {
		t.Errorf("rolledOver = %q, %v, want no rollover", key, ok)
	}
}

func mustTime(t *testing.T, s string) time.Time {
	t.Helper()
	at, err := time.Parse(time.RFC3339, s)
	must(t, err)
	return at
}
