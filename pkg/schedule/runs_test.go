package schedule_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dwsmith1983/interlock/pkg/schedule"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// cronConfig is a cron pipeline with a cutoff and no SLA.
func cronConfig(cron, tz, period string) *types.PipelineConfig {
	return &types.PipelineConfig{Schedule: types.ScheduleConfig{
		Cron: cron, Timezone: tz, Period: period,
		Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:00"},
	}}
}

func utc(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

// each returns f of every record.
func each(recs []types.RunRecord, f func(types.RunRecord) string) []string {
	out := make([]string, 0, len(recs))
	for _, r := range recs {
		out = append(out, f(r))
	}
	return out
}

func runKey(r types.RunRecord) string  { return r.RunKey }
func startBy(r types.RunRecord) string { return r.StartBy.Format(time.RFC3339) }

func TestExpectedRuns_Keys(t *testing.T) {
	tests := []struct {
		name, cron, tz, period, from, to string
		keys, startBy                    []string
	}{
		{name: "daily", cron: "0 1 * * *", period: "current", from: "2026-03-09T00:00:00Z", to: "2026-03-10T00:00:00Z", keys: []string{"2026-03-09"}, startBy: []string{"2026-03-09T01:00:00Z"}},
		{name: "daily, weekdays only", cron: "30 2 * * 1-5", period: "current", from: "2026-03-13T00:00:00Z", to: "2026-03-16T00:00:00Z", keys: []string{"2026-03-13"}},
		{name: "hourly", cron: "5 * * * *", period: "current", from: "2026-03-09T00:00:00Z", to: "2026-03-09T02:00:00Z", keys: []string{"2026-03-09T00", "2026-03-09T01"}, startBy: []string{"2026-03-09T00:05:00Z", "2026-03-09T01:05:00Z"}},
		{name: "every six hours is hourly", cron: "0 */6 * * *", period: "current", from: "2026-03-09T00:00:00Z", to: "2026-03-10T00:00:00Z", keys: []string{"2026-03-09T00", "2026-03-09T06", "2026-03-09T12", "2026-03-09T18"}},
		{name: "hourly, previous", cron: "5 * * * *", period: "previous", from: "2026-03-09T18:00:00Z", to: "2026-03-09T19:00:00Z", keys: []string{"2026-03-09T18"}, startBy: []string{"2026-03-09T19:05:00Z"}},
		{name: "daily, previous", cron: "0 1 * * *", period: "previous", from: "2026-03-17T00:00:00Z", to: "2026-03-18T00:00:00Z", keys: []string{"2026-03-17"}, startBy: []string{"2026-03-18T01:00:00Z"}},
		{name: "empty period is previous", cron: "0 1 * * *", from: "2026-03-17T00:00:00Z", to: "2026-03-18T00:00:00Z", keys: []string{"2026-03-17"}, startBy: []string{"2026-03-18T01:00:00Z"}},
		{name: "keys partly in the window included", cron: "0 1 * * *", period: "current", from: "2026-03-09T12:00:00Z", to: "2026-03-10T12:00:00Z", keys: []string{"2026-03-09", "2026-03-10"}},
		{name: "daily week in Tokyo", cron: "0 6 * * *", tz: "Asia/Tokyo", from: "2026-04-05T15:00:00Z", to: "2026-04-12T15:00:00Z", keys: []string{"2026-04-06", "2026-04-07", "2026-04-08", "2026-04-09", "2026-04-10", "2026-04-11", "2026-04-12"}},
		// 2026-03-08 has no 02:00 in New York and 2026-11-01 has 01:00
		// twice (05:00Z EDT, 06:00Z EST): the repeated hour is one key that
		// starts with its first fire.
		{name: "spring forward", cron: "5 * * * *", tz: "America/New_York", period: "current", from: "2026-03-08T06:00:00Z", to: "2026-03-08T08:00:00Z", keys: []string{"2026-03-08T01", "2026-03-08T03"}, startBy: []string{"2026-03-08T06:05:00Z", "2026-03-08T07:05:00Z"}},
		{name: "fall back", cron: "5 * * * *", tz: "America/New_York", period: "current", from: "2026-11-01T05:00:00Z", to: "2026-11-01T08:00:00Z", keys: []string{"2026-11-01T01", "2026-11-01T02"}, startBy: []string{"2026-11-01T05:05:00Z", "2026-11-01T07:05:00Z"}},
		{name: "fall back, previous", cron: "5 * * * *", tz: "America/New_York", period: "previous", from: "2026-11-01T04:00:00Z", to: "2026-11-01T05:00:00Z", keys: []string{"2026-11-01T00"}, startBy: []string{"2026-11-01T05:05:00Z"}},
		// The hour after the gap starts at its own fire, and the hour before
		// it, with previous, at that same fire.
		{name: "spring forward, hourly, previous", cron: "40 * * * *", tz: "America/New_York", period: "previous",
			from: "2026-03-08T06:00:00Z", to: "2026-03-08T08:00:00Z",
			keys: []string{"2026-03-08T01", "2026-03-08T03"}, startBy: []string{"2026-03-08T07:40:00Z", "2026-03-08T08:40:00Z"}},
		{name: "spring forward, hourly, current", cron: "40 * * * *", tz: "America/New_York", period: "current",
			from: "2026-03-08T06:00:00Z", to: "2026-03-08T08:00:00Z",
			keys: []string{"2026-03-08T01", "2026-03-08T03"}, startBy: []string{"2026-03-08T06:40:00Z", "2026-03-08T07:40:00Z"}},
		// A daily time inside a spring-forward gap falls at the gap's end.
		{name: "daily in the gap, New York", cron: "0 2 * * *", tz: "America/New_York", period: "current",
			from: "2026-03-08T05:00:00Z", to: "2026-03-09T04:00:00Z", keys: []string{"2026-03-08"}, startBy: []string{"2026-03-08T07:00:00Z"}},
		{name: "daily in the gap, New York, previous", cron: "0 2 * * *", tz: "America/New_York", period: "previous",
			from: "2026-03-07T05:00:00Z", to: "2026-03-08T05:00:00Z", keys: []string{"2026-03-07"}, startBy: []string{"2026-03-08T07:00:00Z"}},
		{name: "daily in the gap, Berlin", cron: "30 2 * * *", tz: "Europe/Berlin", period: "current",
			from: "2026-03-28T23:00:00Z", to: "2026-03-29T22:00:00Z", keys: []string{"2026-03-29"}, startBy: []string{"2026-03-29T01:00:00Z"}},
		{name: "daily in the gap, London", cron: "30 1 * * *", tz: "Europe/London", period: "current",
			from: "2026-03-29T00:00:00Z", to: "2026-03-29T23:00:00Z", keys: []string{"2026-03-29"}, startBy: []string{"2026-03-29T01:00:00Z"}},
		{name: "daily in a midnight gap, Santiago", cron: "0 0 * * *", tz: "America/Santiago", period: "current",
			from: "2026-09-06T04:00:00Z", to: "2026-09-07T03:00:00Z", keys: []string{"2026-09-06"}, startBy: []string{"2026-09-06T04:00:00Z"}},
		// A daily time in the repeated hour gives one run at its first occurrence.
		{name: "daily in the repeated hour", cron: "30 1 * * *", tz: "America/New_York", period: "current",
			from: "2026-11-01T04:00:00Z", to: "2026-11-02T05:00:00Z", keys: []string{"2026-11-01"}, startBy: []string{"2026-11-01T05:30:00Z"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recs, err := schedule.ExpectedRuns(cronConfig(tt.cron, tt.tz, tt.period), utc(tt.from), utc(tt.to))
			require.NoError(t, err)
			assert.Equal(t, tt.keys, each(recs, runKey))
			if tt.startBy != nil {
				assert.Equal(t, tt.startBy, each(recs, startBy))
			}
		})
	}
	week, err := schedule.ExpectedRuns(cronConfig("5 * * * *", "", ""), utc("2026-04-06T00:00:00Z"), utc("2026-04-13T00:00:00Z"))
	require.NoError(t, err)
	assert.Len(t, week, 168, "hourly over a week")
}

func TestExpectedRuns_Include(t *testing.T) {
	cfg := &types.PipelineConfig{Schedule: types.ScheduleConfig{
		Timezone: "America/New_York",
		Include:  &types.InclusionConfig{Dates: []string{"2026-09-01", "2026-01-05", "2026-03-09"}},
		Time:     "07:30",
	}}
	// 2026-03-09 is from's date in New York, though 01:00Z on the 10th.
	from, to := utc("2026-03-10T01:00:00Z"), utc("2026-03-11T00:00:00Z")

	recs, err := schedule.ExpectedRuns(cfg, from, to)
	require.NoError(t, err)
	assert.Equal(t, []string{"2026-03-09", "2026-09-01"}, each(recs, runKey))
	assert.Equal(t, []string{"2026-03-09T11:30:00Z", "2026-09-01T11:30:00Z"}, each(recs, startBy))

	// 02:30 does not exist on 2026-03-08 in New York: it falls at 03:00 EDT.
	gap := &types.PipelineConfig{Schedule: types.ScheduleConfig{
		Timezone: "America/New_York", Include: &types.InclusionConfig{Dates: []string{"2026-03-08"}}, Time: "02:30",
	}}
	recs, err = schedule.ExpectedRuns(gap, utc("2026-03-08T05:00:00Z"), utc("2026-03-09T05:00:00Z"))
	require.NoError(t, err)
	assert.Equal(t, []string{"2026-03-08T07:00:00Z"}, each(recs, startBy), "schedule.time in the gap")

	cfg.Schedule.Time = ""
	recs, err = schedule.ExpectedRuns(cfg, from, to)
	require.NoError(t, err)
	assert.Equal(t, []string{"0001-01-01T00:00:00Z", "0001-01-01T00:00:00Z"}, each(recs, startBy), "no schedule.time")
}

func TestExpectedRuns_Times(t *testing.T) {
	at := func(s string) *time.Time { v := utc(s); return &v }
	tests := []struct {
		name, cron, cutoff, cutoffAt, from, wantKey string
		cutoffOffset                                int
		sla                                         *types.SLAConfig
		warn, breach                                *time.Time
	}{
		{name: "daily with day offsets", cron: "0 1 * * *", cutoff: "10:00", cutoffOffset: 1,
			sla:      &types.SLAConfig{Deadline: "08:00", DeadlineDayOffset: 1, ExpectedDuration: "30m"},
			cutoffAt: "2026-03-10T10:00:00Z", warn: at("2026-03-10T07:30:00Z"), breach: at("2026-03-10T08:00:00Z"),
			from: "2026-03-09T00:00:00Z", wantKey: "2026-03-09"},
		{name: "hourly falls in the next hour", cron: "5 * * * *", cutoff: ":30",
			sla:      &types.SLAConfig{Deadline: ":45", ExpectedDuration: "10m"},
			cutoffAt: "2026-03-09T19:30:00Z", warn: at("2026-03-09T19:35:00Z"), breach: at("2026-03-09T19:45:00Z"),
			from: "2026-03-09T18:00:00Z", wantKey: "2026-03-09T18"},
		{name: "daily deadline on an hourly key", cron: "5 * * * *", cutoff: ":30",
			sla:      &types.SLAConfig{Deadline: "08:00", ExpectedDuration: "10m"},
			cutoffAt: "2026-03-09T19:30:00Z", from: "2026-03-09T18:00:00Z", wantKey: "2026-03-09T18"},
		{name: "warning at whole seconds", cron: "0 1 * * *", cutoff: "10:00",
			sla:      &types.SLAConfig{Deadline: "08:00", ExpectedDuration: "30m0.5s"},
			cutoffAt: "2026-03-09T10:00:00Z", warn: at("2026-03-09T07:29:59Z"), breach: at("2026-03-09T08:00:00Z"),
			from: "2026-03-09T00:00:00Z", wantKey: "2026-03-09"},
		{name: "no cutoff, no SLA", cron: "0 1 * * *", cutoffAt: "0001-01-01T00:00:00Z", from: "2026-03-09T00:00:00Z", wantKey: "2026-03-09"},
		{name: "relative SLA only", cron: "0 1 * * *", cutoff: "10:00",
			sla:      &types.SLAConfig{MaxDuration: "2h"},
			cutoffAt: "2026-03-09T10:00:00Z", from: "2026-03-09T00:00:00Z", wantKey: "2026-03-09"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := cronConfig(tt.cron, "", "")
			cfg.Schedule.Trigger.Cutoff = tt.cutoff
			cfg.Schedule.Trigger.CutoffDayOffset = tt.cutoffOffset
			cfg.SLA = tt.sla
			from := utc(tt.from)
			recs, err := schedule.ExpectedRuns(cfg, from, from.Add(time.Minute))
			require.NoError(t, err)
			require.Len(t, recs, 1)
			rec := recs[0]
			assert.Equal(t, tt.wantKey, rec.RunKey)
			assert.Equal(t, tt.cutoffAt, rec.CutoffAt.Format(time.RFC3339))
			assert.Equal(t, time.UTC, rec.CutoffAt.Location())
			assert.Equal(t, time.UTC, rec.StartBy.Location())
			assert.Equal(t, tt.warn, rec.SLAWarningAt)
			assert.Equal(t, tt.breach, rec.SLABreachAt)
		})
	}
}

func TestExpectedRuns_ScheduledFrom(t *testing.T) {
	from, to := utc("2026-03-09T00:00:00Z"), utc("2026-03-10T00:00:00Z")
	scheduledFrom := func(edit func(*types.PipelineConfig)) string {
		cfg := cronConfig("0 1 * * *", "UTC", "")
		cfg.SLA = &types.SLAConfig{Deadline: "08:00", ExpectedDuration: "30m"}
		edit(cfg)
		recs, err := schedule.ExpectedRuns(cfg, from, to)
		require.NoError(t, err)
		require.Len(t, recs, 1)
		return recs[0].ScheduledFrom
	}
	base := scheduledFrom(func(*types.PipelineConfig) {})

	assert.Regexp(t, `^[0-9a-f]{16}$`, base)
	assert.Equal(t, base, scheduledFrom(func(*types.PipelineConfig) {}), "same config")
	assert.Equal(t, base, scheduledFrom(func(c *types.PipelineConfig) { c.Schedule.Period = types.SchedulePeriodPrevious }), "empty period is previous")
	assert.Equal(t, base, scheduledFrom(func(c *types.PipelineConfig) { c.Schedule.Exclude = &types.ExclusionConfig{Weekends: true} }), "exclusions")
	assert.Equal(t, scheduledFrom(func(c *types.PipelineConfig) {
		c.Schedule.Include = &types.InclusionConfig{Dates: []string{"2026-03-01", "2026-03-02"}}
	}), scheduledFrom(func(c *types.PipelineConfig) {
		c.Schedule.Include = &types.InclusionConfig{Dates: []string{"2026-03-02", "2026-03-01"}}
	}), "include dates in another order (before from, so hashed with no run)")

	changes := []struct {
		field string
		edit  func(*types.PipelineConfig)
	}{
		{"cron", func(c *types.PipelineConfig) { c.Schedule.Cron = "0 2 * * *" }},
		{"timezone", func(c *types.PipelineConfig) { c.Schedule.Timezone = "Europe/London" }},
		{"include dates", func(c *types.PipelineConfig) {
			c.Schedule.Include = &types.InclusionConfig{Dates: []string{"2026-03-01"}}
		}},
		{"time", func(c *types.PipelineConfig) { c.Schedule.Time = "07:30" }},
		{"period", func(c *types.PipelineConfig) { c.Schedule.Period = types.SchedulePeriodCurrent }},
		{"cutoff", func(c *types.PipelineConfig) { c.Schedule.Trigger.Cutoff = "22:00" }},
		{"cutoffDayOffset", func(c *types.PipelineConfig) { c.Schedule.Trigger.CutoffDayOffset = 1 }},
		{"sla deadline", func(c *types.PipelineConfig) { c.SLA.Deadline = "09:00" }},
		{"deadlineDayOffset", func(c *types.PipelineConfig) { c.SLA.DeadlineDayOffset = 1 }},
		{"expectedDuration", func(c *types.PipelineConfig) { c.SLA.ExpectedDuration = "45m" }},
		{"sla timezone", func(c *types.PipelineConfig) { c.SLA.Timezone = "Asia/Tokyo" }},
	}
	for _, tt := range changes {
		assert.NotEqual(t, base, scheduledFrom(tt.edit), tt.field)
	}
}

func TestExpectedRuns_Errors(t *testing.T) {
	from, to := utc("2026-03-09T00:00:00Z"), utc("2026-03-10T00:00:00Z")
	tests := []struct {
		name, field string
		cfg         *types.PipelineConfig
	}{
		{"invalid cron", "schedule.cron", cronConfig("not a cron", "", "")},
		{"bad timezone", "schedule.timezone", cronConfig("0 1 * * *", "Mars/Olympus", "")},
		{"unknown period", "schedule.period", cronConfig("0 1 * * *", "", "next")},
		{"bad include date", "schedule.include", &types.PipelineConfig{Schedule: types.ScheduleConfig{Include: &types.InclusionConfig{Dates: []string{"2026-3-9"}}}}},
		{"bad sla timezone", "sla.timezone", &types.PipelineConfig{Schedule: types.ScheduleConfig{Cron: "0 1 * * *"}, SLA: &types.SLAConfig{Timezone: "Mars/Olympus"}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recs, err := schedule.ExpectedRuns(tt.cfg, from, to)
			require.Error(t, err)
			assert.Contains(t, err.Error(), tt.field)
			assert.Nil(t, recs)
		})
	}

	recs, err := schedule.ExpectedRuns(&types.PipelineConfig{}, from, to)
	assert.NoError(t, err)
	assert.Nil(t, recs, "no cron and no include dates")
}
