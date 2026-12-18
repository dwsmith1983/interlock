package schedule_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dwsmith1983/interlock/pkg/schedule"
	"github.com/dwsmith1983/interlock/pkg/types"
)

func TestStartByTime(t *testing.T) {
	utc := time.UTC
	newYork, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)
	tokyo, err := time.LoadLocation("Asia/Tokyo")
	require.NoError(t, err)
	berlin, err := time.LoadLocation("Europe/Berlin")
	require.NoError(t, err)
	// Chile moves its clocks forward at local midnight, so 2026-09-06 00:00
	// does not exist there.
	santiago, err := time.LoadLocation("America/Santiago")
	require.NoError(t, err)
	// Lord Howe Island moves its clocks forward half an hour, so 2026-10-04
	// 02:00 to 02:30 does not exist there.
	lordHowe, err := time.LoadLocation("Australia/Lord_Howe")
	require.NoError(t, err)

	tests := []struct {
		name    string
		cron    string
		key     string
		loc     *time.Location
		want    string // RFC3339 in UTC; empty means no fire in the window
		wantErr bool
	}{
		{name: "daily", cron: "0 8 * * *", key: "2026-03-10", loc: utc, want: "2026-03-10T08:00:00Z"},
		{name: "weekday on saturday", cron: "0 8 * * 1-5", key: "2026-03-14", loc: utc},
		{name: "weekday on friday", cron: "0 8 * * 1-5", key: "2026-03-13", loc: newYork, want: "2026-03-13T12:00:00Z"},
		{name: "monthly first", cron: "30 6 1 * *", key: "2026-04-01", loc: utc, want: "2026-04-01T06:30:00Z"},
		{name: "monthly other day", cron: "30 6 1 * *", key: "2026-04-02", loc: utc},
		{name: "list", cron: "0 8 1,15 * *", key: "2026-03-15", loc: utc, want: "2026-03-15T08:00:00Z"},
		{name: "dom or dow", cron: "0 8 13 * 1", key: "2026-03-09", loc: utc, want: "2026-03-09T08:00:00Z"},
		{name: "dom or dow, neither", cron: "0 8 13 * 1", key: "2026-03-10", loc: utc},
		{name: "tokyo", cron: "0 1 * * *", key: "2026-03-11", loc: tokyo, want: "2026-03-10T16:00:00Z"},
		{name: "hourly key", cron: "5 * * * *", key: "2026-03-10T10", loc: utc, want: "2026-03-10T10:05:00Z"},
		{name: "hourly key, step", cron: "*/20 * * * *", key: "2026-03-10T10", loc: utc, want: "2026-03-10T10:00:00Z"},
		{name: "daily cron, hourly key", cron: "0 8 * * *", key: "2026-03-10T10", loc: utc},
		{name: "daily cron, its hour", cron: "0 8 * * *", key: "2026-03-10T08", loc: utc, want: "2026-03-10T08:00:00Z"},
		// A daily time in the gap falls at the gap's end (03:00 EDT), the
		// first occurrence of a repeated time.
		{name: "dst spring forward", cron: "30 2 * * *", key: "2026-03-08", loc: newYork, want: "2026-03-08T07:00:00Z"},
		{name: "dst spring forward, previous day", cron: "30 2 * * *", key: "2026-03-07", loc: newYork, want: "2026-03-07T07:30:00Z"},
		{name: "dst spring forward, daily cron, hourly key in the gap", cron: "30 2 * * *", key: "2026-03-08T02", loc: newYork},
		{name: "dst fall back", cron: "30 1 * * *", key: "2026-11-01", loc: newYork, want: "2026-11-01T05:30:00Z"},
		{name: "dst fall back, EST morning", cron: "0 8 * * *", key: "2026-11-01", loc: newYork, want: "2026-11-01T13:00:00Z"},
		{name: "dst fall back, 25-hour day", cron: "30 23 * * *", key: "2026-11-01", loc: newYork, want: "2026-11-02T04:30:00Z"},
		{name: "dst spring forward, late evening", cron: "30 23 * * *", key: "2026-03-08", loc: newYork, want: "2026-03-09T03:30:00Z"},
		{name: "dst spring forward, window ends at the real midnight", cron: "30 0 * * 1", key: "2026-03-08", loc: newYork},
		{name: "hourly key, repeated hour", cron: "*/20 * * * *", key: "2026-11-01T01", loc: newYork, want: "2026-11-01T05:00:00Z"},
		{name: "hourly key, hour before the gap", cron: "*/20 * * * *", key: "2026-03-08T01", loc: newYork, want: "2026-03-08T06:00:00Z"},
		{name: "hourly key, nonexistent hour", cron: "*/20 * * * *", key: "2026-03-08T02", loc: newYork},
		{name: "hourly key, hour after the gap", cron: "*/20 * * * *", key: "2026-03-08T03", loc: newYork, want: "2026-03-08T07:00:00Z"},
		{name: "hourly key, repeated hour east of UTC", cron: "*/20 * * * *", key: "2026-10-25T02", loc: berlin, want: "2026-10-25T00:00:00Z"},
		{name: "hourly key, hour before the repeated hour east of UTC", cron: "*/20 * * * *", key: "2026-10-25T01", loc: berlin, want: "2026-10-24T23:00:00Z"},
		// An hourly key skips the fires in the gap: 02:00 and 02:20 would
		// fall at 02:30, before the hour's own first fire.
		{name: "hourly key, partly in a half-hour gap", cron: "*/20 * * * *", key: "2026-10-04T02", loc: lordHowe, want: "2026-10-03T15:40:00Z"},
		{name: "daily key, midnight gap", cron: "30 23 * * *", key: "2026-09-06", loc: santiago, want: "2026-09-07T02:30:00Z"},
		{name: "daily key, midnight cron in a midnight gap", cron: "0 0 * * *", key: "2026-09-06", loc: santiago, want: "2026-09-06T04:00:00Z"},
		{name: "daily key, day before a midnight gap", cron: "30 23 * * *", key: "2026-09-05", loc: santiago, want: "2026-09-06T03:30:00Z"},
		{name: "leap day, next fire years away", cron: "0 0 29 2 *", key: "2026-03-10", loc: utc},
		{name: "never fires", cron: "0 0 31 2 *", key: "2026-03-10", loc: utc},
		{name: "bad cron", cron: "not a cron", key: "2026-03-10", loc: utc, wantErr: true},
		{name: "TZ prefix with no spaces", cron: "TZ=UTC\t0\t8\t*\t*", key: "2026-03-10", loc: utc, wantErr: true},
		{name: "bad key", cron: "0 8 * * *", key: "2026-3-10", loc: utc, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok, err := schedule.StartByTime(tt.cron, tt.key, tt.loc)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tt.want == "" {
				assert.False(t, ok, "got %s", got.UTC().Format(time.RFC3339))
				return
			}
			assert.True(t, ok)
			assert.Equal(t, tt.want, got.UTC().Format(time.RFC3339))
		})
	}
}

func TestSLADeadlineFitsDate(t *testing.T) {
	tests := []struct {
		deadline, date string
		want           bool
	}{
		{":30", "2026-03-10T07", true},
		{"10:00", "2026-03-10", true},
		{":30", "2026-03-10", false},
		{"10:00", "2026-03-10T07", false},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, schedule.SLADeadlineFitsDate(tt.deadline, tt.date), "deadline %q, date %q", tt.deadline, tt.date)
	}
}

func cutoffConfig(cutoff string, offset int, tz string) *types.PipelineConfig {
	return &types.PipelineConfig{Schedule: types.ScheduleConfig{
		Timezone: tz,
		Trigger:  &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: cutoff, CutoffDayOffset: offset},
	}}
}

func TestResolveCutoffTime(t *testing.T) {
	tests := []struct {
		name string
		cfg  *types.PipelineConfig
		key  string
		want string // RFC3339 in UTC; empty means the zero time
	}{
		{"same day", cutoffConfig("14:00", 0, "UTC"), "2026-03-10", "2026-03-10T14:00:00Z"},
		{"offset 1", cutoffConfig("02:00", 1, "UTC"), "2026-03-10", "2026-03-11T02:00:00Z"},
		{"offset across month", cutoffConfig("02:00", 1, "UTC"), "2026-03-31", "2026-04-01T02:00:00Z"},
		{"new york", cutoffConfig("14:00", 0, "America/New_York"), "2026-03-10", "2026-03-10T18:00:00Z"},
		// The cutoff is the first instant the local clock reads the cutoff or
		// later. 02:30 does not exist in New York on 2026-03-08, so it is the
		// gap's end, 03:00 EDT; a repeated wall time is its first occurrence.
		{"offset over DST start", cutoffConfig("02:30", 1, "America/New_York"), "2026-03-07", "2026-03-08T07:00:00Z"},
		{"DST end, first occurrence", cutoffConfig("01:30", 0, "America/New_York"), "2026-11-01", "2026-11-01T05:30:00Z"},
		{"DST end east of UTC, first occurrence", cutoffConfig("02:30", 0, "Europe/Berlin"), "2026-10-25", "2026-10-25T00:30:00Z"},
		{"DST start east of UTC", cutoffConfig("02:30", 0, "Europe/Berlin"), "2026-03-29", "2026-03-29T01:00:00Z"},
		{"hourly into the DST gap", cutoffConfig(":15", 0, "America/New_York"), "2026-03-08T01", "2026-03-08T07:00:00Z"},
		{"hourly", cutoffConfig(":15", 0, "UTC"), "2026-03-10T10", "2026-03-10T11:15:00Z"},
		{"hourly at day end", cutoffConfig(":15", 0, "UTC"), "2026-03-10T23", "2026-03-11T00:15:00Z"},
		// A cutoff of the other cadence still applies: a daily cutoff covers
		// the hourly keys of its date, and an hourly one falls MM minutes
		// after a daily key's day ends.
		{"daily cutoff, hourly key", cutoffConfig("14:00", 0, "UTC"), "2026-03-10T10", "2026-03-10T14:00:00Z"},
		{"daily cutoff with offset, hourly key", cutoffConfig("02:00", 1, "UTC"), "2026-03-10T23", "2026-03-11T02:00:00Z"},
		{"hourly cutoff, daily key", cutoffConfig(":15", 0, "UTC"), "2026-03-10", "2026-03-11T00:15:00Z"},
		{"hourly cutoff, daily key, new york", cutoffConfig(":15", 0, "America/New_York"), "2026-03-10", "2026-03-11T04:15:00Z"},
		// 02:30 on 2026-03-08 does not exist in New York, nor 00:15 in Havana,
		// where the clock jumps from midnight to 01:00: each is the gap's end.
		{"daily cutoff, hourly key, into the DST gap", cutoffConfig("02:30", 0, "America/New_York"), "2026-03-08T01", "2026-03-08T07:00:00Z"},
		{"hourly cutoff, daily key, into the DST gap", cutoffConfig(":15", 0, "America/Havana"), "2026-03-07", "2026-03-08T05:00:00Z"},
		{"sla timezone fallback", func() *types.PipelineConfig {
			c := cutoffConfig("14:00", 0, "")
			c.SLA = &types.SLAConfig{Timezone: "America/New_York"}
			return c
		}(), "2026-03-10", "2026-03-10T18:00:00Z"},
		{"bad key", cutoffConfig("14:00", 0, "UTC"), "2026-3-10", ""},
		{"one-digit hour", cutoffConfig(":15", 0, "UTC"), "2026-03-10T7", ""},
		{"hour 24", cutoffConfig(":15", 0, "UTC"), "2026-03-10T24", ""},
		{"no cutoff", cutoffConfig("", 0, "UTC"), "2026-03-10", ""},
		{"none", &types.PipelineConfig{}, "2026-03-10", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := schedule.ResolveCutoffTime(tt.cfg, tt.key)
			if tt.want == "" {
				assert.True(t, got.IsZero(), "got %s", got.UTC().Format(time.RFC3339))
				return
			}
			assert.Equal(t, tt.want, got.UTC().Format(time.RFC3339))
		})
	}
}

func TestResolveSLADate(t *testing.T) {
	sensor := func(offset int) *types.PipelineConfig {
		return &types.PipelineConfig{SLA: &types.SLAConfig{Deadline: "10:00", DeadlineDayOffset: offset}}
	}
	cronOffset1 := &types.PipelineConfig{
		Schedule: types.ScheduleConfig{Cron: "0 8 * * *"},
		SLA:      &types.SLAConfig{Deadline: "10:00", DeadlineDayOffset: 1},
	}

	tests := []struct {
		name string
		cfg  *types.PipelineConfig
		date string
		want string
	}{
		{"offset 0 same day", sensor(0), "2026-03-10", "2026-03-10"},
		{"offset 1 next day", sensor(1), "2026-03-10", "2026-03-11"},
		{"offset 1 month end", sensor(1), "2026-03-31", "2026-04-01"},
		{"cron pipeline with offset 1 shifted", cronOffset1, "2026-03-10", "2026-03-11"},
		{"composite date unchanged", sensor(1), "2026-03-10T13", "2026-03-10T13"},
		{"hourly deadline unchanged", &types.PipelineConfig{SLA: &types.SLAConfig{Deadline: ":30", DeadlineDayOffset: 1}}, "2026-03-10", "2026-03-10"},
		{"unparseable date unchanged", sensor(1), "bad", "bad"},
		{"nil SLA unchanged", &types.PipelineConfig{}, "2026-03-10", "2026-03-10"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := schedule.ResolveSLADate(tt.cfg, tt.date)
			if got != tt.want {
				t.Errorf("ResolveSLADate(cfg, %q) = %q, want %q", tt.date, got, tt.want)
			}
		})
	}
}
