package lambda

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/dwsmith1983/interlock/pkg/types"
)

func cutoffConfig(cutoff string, offset int, tz string) *types.PipelineConfig {
	return &types.PipelineConfig{Schedule: types.ScheduleConfig{
		Timezone: tz,
		Trigger:  &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: cutoff, CutoffDayOffset: offset},
	}}
}

// TestRunKeysMatchExecutionDates: StartByTime returns no error, and a run key
// has a cutoff, exactly when the key is a valid execution date.
func TestRunKeysMatchExecutionDates(t *testing.T) {
	for _, key := range []string{"2026-03-10", "2026-03-10T07", "20260310", "2026-03-10T", "2026-03-10t07",
		"2026-03-10T07x", "2026-03-10x", "2026-03-10T7", "2026-03-10T24", "2026-03-10T7x", "2026-03-10T 7",
		"2026-03-10T+7", "2026-03-10xyz", "2026-02-30", "2026-02-30T07", "", "T07"} {
		_, _, err := StartByTime("0 8 * * *", key, time.UTC)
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
