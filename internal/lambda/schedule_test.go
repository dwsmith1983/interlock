package lambda

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dwsmith1983/interlock/pkg/schedule"
	"github.com/dwsmith1983/interlock/pkg/types"
)

func cutoffConfig(cutoff string, offset int, tz string) *types.PipelineConfig {
	return &types.PipelineConfig{Schedule: types.ScheduleConfig{
		Timezone: tz,
		Trigger:  &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: cutoff, CutoffDayOffset: offset},
	}}
}

// TestRunKeysMatchExecutionDates: schedule.StartByTime returns no error, and
// a run key has a cutoff, exactly when the key is a valid execution date.
func TestRunKeysMatchExecutionDates(t *testing.T) {
	for _, key := range []string{"2026-03-10", "2026-03-10T07", "20260310", "2026-03-10T", "2026-03-10t07",
		"2026-03-10T07x", "2026-03-10x", "2026-03-10T7", "2026-03-10T24", "2026-03-10T7x", "2026-03-10T 7",
		"2026-03-10T+7", "2026-03-10xyz", "2026-02-30", "2026-02-30T07", "", "T07"} {
		_, _, err := schedule.StartByTime("0 8 * * *", key, time.UTC)
		assert.Equal(t, !IsValidExecutionDate(key), err != nil, "start-by, key %q", key)
		for _, cutoff := range []string{"14:00", ":15"} {
			assert.Equal(t, !IsValidExecutionDate(key), ResolveCutoffTime(cutoffConfig(cutoff, 0, "UTC"), key).IsZero(), "key %q, cutoff %q", key, cutoff)
		}
	}
}

func TestCutoffPassed(t *testing.T) {
	cfg := cutoffConfig("14:00", 0, "UTC")
	at := func(h, m int) time.Time { return time.Date(2026, 3, 10, h, m, 0, 0, time.UTC) }
	assert.False(t, CutoffPassed(cfg, "2026-03-10", at(13, 59)))
	assert.True(t, CutoffPassed(cfg, "2026-03-10", at(14, 0)))
	assert.True(t, CutoffPassed(cfg, "2026-03-10", at(14, 1)))
	assert.False(t, CutoffPassed(cutoffConfig("", 0, "UTC"), "2026-03-10", at(14, 1)))
}

func TestResolveScheduleID(t *testing.T) {
	stream := &types.PipelineConfig{Schedule: types.ScheduleConfig{Trigger: &types.TriggerCondition{Key: "upstream"}}}
	assert.Equal(t, "stream", ResolveScheduleID(stream))
	assert.Equal(t, "cron", ResolveScheduleID(&types.PipelineConfig{Schedule: types.ScheduleConfig{Cron: "0 8 * * *"}}))
}

func TestResolveTriggerLockTTL_Default(t *testing.T) {
	t.Setenv("SFN_TIMEOUT_SECONDS", "")
	got := ResolveTriggerLockTTL()
	assert.Equal(t, 4*time.Hour+30*time.Minute, got)
}

func TestResolveTriggerLockTTL_FromEnv(t *testing.T) {
	t.Setenv("SFN_TIMEOUT_SECONDS", "14400")
	got := ResolveTriggerLockTTL()
	assert.Equal(t, 14400*time.Second+30*time.Minute, got)
}

func TestResolveTriggerLockTTL_InvalidEnv(t *testing.T) {
	t.Setenv("SFN_TIMEOUT_SECONDS", "not-a-number")
	got := ResolveTriggerLockTTL()
	assert.Equal(t, 4*time.Hour+30*time.Minute, got)
}

func TestResolveTriggerLockTTL_ZeroFallsBackToDefault(t *testing.T) {
	t.Setenv("SFN_TIMEOUT_SECONDS", "0")
	got := ResolveTriggerLockTTL()
	assert.Equal(t, 4*time.Hour+30*time.Minute, got)
}

func TestResolveTriggerLockTTL_NegativeFallsBackToDefault(t *testing.T) {
	t.Setenv("SFN_TIMEOUT_SECONDS", "-100")
	got := ResolveTriggerLockTTL()
	assert.Equal(t, 4*time.Hour+30*time.Minute, got)
}

func TestExpectedRuns_DropsExclusions(t *testing.T) {
	cfg := &types.PipelineConfig{Schedule: types.ScheduleConfig{
		Cron: "0 1 * * *", Period: types.SchedulePeriodCurrent,
		Exclude: &types.ExclusionConfig{Weekends: true, Dates: []string{"2026-03-11"}},
	}}
	from := time.Date(2026, 3, 9, 0, 0, 0, 0, time.UTC) // a Monday
	recs, err := ExpectedRuns(cfg, from, from.AddDate(0, 0, 7))
	require.NoError(t, err)
	require.Len(t, recs, 4)
	assert.Equal(t, []string{"2026-03-09", "2026-03-10", "2026-03-12", "2026-03-13"},
		[]string{recs[0].RunKey, recs[1].RunKey, recs[2].RunKey, recs[3].RunKey})
}

// TestExpectedRuns_MatchesWatchdogTimes: with period current, each run's times
// are the ones the watchdog computes for its key from the config.
func TestExpectedRuns_MatchesWatchdogTimes(t *testing.T) {
	cfg := &types.PipelineConfig{
		Schedule: types.ScheduleConfig{
			Cron: "30 1 * * *", Timezone: "America/New_York", Period: types.SchedulePeriodCurrent,
			Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "02:30", CutoffDayOffset: 1},
		},
		SLA: &types.SLAConfig{Deadline: "09:00", DeadlineDayOffset: 1, ExpectedDuration: "45m", Timezone: "Europe/London"},
	}
	loc := ResolveTimezone(cfg.Schedule.Timezone)
	// Over New York's spring-forward day, so the 02:30 cutoff falls in the gap once.
	from := time.Date(2026, 3, 4, 0, 0, 0, 0, loc)
	recs, err := ExpectedRuns(cfg, from, from.AddDate(0, 0, 8))
	require.NoError(t, err)
	require.Len(t, recs, 8)
	for _, r := range recs {
		startBy, ok, err := schedule.StartByTime(cfg.Schedule.Cron, r.RunKey, loc)
		require.NoError(t, err)
		require.True(t, ok, r.RunKey)
		assert.True(t, startBy.Equal(r.StartBy), "%s start-by %s, want %s", r.RunKey, r.StartBy, startBy)
		assert.True(t, ResolveCutoffTime(cfg, r.RunKey).Equal(r.CutoffAt), "%s cutoff", r.RunKey)

		calc, err := HandleSLACalculate(SLAMonitorInput{
			Date: ResolveSLADate(cfg, r.RunKey), Deadline: cfg.SLA.Deadline,
			ExpectedDuration: cfg.SLA.ExpectedDuration, Timezone: cfg.SLA.Timezone,
		}, from)
		require.NoError(t, err)
		require.True(t, r.SLABreachAt != nil && r.SLAWarningAt != nil, r.RunKey)
		assert.Equal(t, calc.BreachAt, r.SLABreachAt.Format(time.RFC3339), r.RunKey)
		assert.Equal(t, calc.WarningAt, r.SLAWarningAt.Format(time.RFC3339), r.RunKey)
	}
}
