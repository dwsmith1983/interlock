package types_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/dwsmith1983/interlock/pkg/types"
)

func TestDateRange_UnmarshalJSON(t *testing.T) {
	var single types.DateRange
	require.NoError(t, json.Unmarshal([]byte(`"2026-12-25"`), &single))
	assert.Equal(t, types.DateRange{From: "2026-12-25", To: "2026-12-25"}, single)

	var span types.DateRange
	require.NoError(t, json.Unmarshal([]byte(`{"from":"2026-12-24","to":"2027-01-02"}`), &span))
	assert.Equal(t, types.DateRange{From: "2026-12-24", To: "2027-01-02"}, span)

	var bad types.DateRange
	assert.Error(t, json.Unmarshal([]byte(`42`), &bad))
}

func TestDateRange_Contains(t *testing.T) {
	r := types.DateRange{From: "2026-12-24", To: "2027-01-02"}
	for _, d := range []string{"2026-12-24", "2026-12-31", "2027-01-02"} {
		assert.True(t, r.Contains(d), d)
	}
	for _, d := range []string{"2026-12-23", "2027-01-03"} {
		assert.False(t, r.Contains(d), d)
	}
}

func TestMapping_Criticality(t *testing.T) {
	var nilMapping *types.Mapping
	assert.Equal(t, types.LevelCritical, nilMapping.Criticality("x"))
	assert.Equal(t, types.LevelCritical, (&types.Mapping{}).Criticality("x"))

	m := &types.Mapping{Pipelines: map[string]types.PipelineLevel{
		"orders-daily":  {Criticality: types.LevelLow},
		"orders-hourly": {Criticality: types.LevelHigh},
		"orders-weekly": {Criticality: types.LevelNonCritical},
		"blank":         {},
		"typo":          {Criticality: "urgent"},
	}}
	assert.Equal(t, types.LevelLow, m.Criticality("orders-daily"))
	assert.Equal(t, types.LevelHigh, m.Criticality("orders-hourly"))
	assert.Equal(t, types.LevelNonCritical, m.Criticality("orders-weekly"))
	assert.Equal(t, types.LevelCritical, m.Criticality("blank"), "no level is critical")
	assert.Equal(t, types.LevelCritical, m.Criticality("typo"), "an unknown level is critical")
	assert.Equal(t, types.LevelCritical, m.Criticality("other"), "no entry is critical")
	assert.Equal(t, types.LevelCritical, m.Criticality(""), "no pipeline is critical")

	var row types.Mapping // the row Terraform writes: team is ignored
	require.NoError(t, json.Unmarshal([]byte(`{"pipelines":{"orders-daily":{"criticality":"high","team":true}},"levels":{"high":{"reminder":"30m"}}}`), &row))
	assert.Equal(t, types.LevelHigh, row.Criticality("orders-daily"))
}

// TestMapping_Reminds: only a level whose reminder is exactly "none" stops
// reminders; a nil mapping, a missing entry and any other value remind.
func TestMapping_Reminds(t *testing.T) {
	var nilMapping *types.Mapping
	assert.True(t, nilMapping.Reminds(types.LevelNonCritical), "nil mapping")
	assert.True(t, (&types.Mapping{}).Reminds(types.LevelNonCritical), "no levels")

	var row types.Mapping
	require.NoError(t, json.Unmarshal([]byte(`{"levels":{"critical":{"reminder":"10m"},"low":{"reminder":""},"non-critical":{"reminder":"none"}}}`), &row))
	assert.True(t, row.Reminds(types.LevelCritical), "interval")
	assert.True(t, row.Reminds(types.LevelLow), "empty reminder")
	assert.True(t, row.Reminds("urgent"), "missing level")
	assert.False(t, row.Reminds(types.LevelNonCritical), "none")
}

// TestMapping_ReminderInterval: "<n>m" and "<n>h" parse; none, an empty or
// unparsed value, a missing level and a nil mapping give 0.
func TestMapping_ReminderInterval(t *testing.T) {
	assert.Zero(t, (*types.Mapping)(nil).ReminderInterval(types.LevelCritical), "nil mapping")
	row := types.Mapping{Levels: map[string]types.LevelConfig{"critical": {Reminder: "10m"}, "high": {Reminder: "2h"},
		"low": {Reminder: ""}, "non-critical": {Reminder: "none"}, "bad": {Reminder: "5x"}}}
	for level, want := range map[string]time.Duration{"critical": 10 * time.Minute, "high": 2 * time.Hour, "low": 0, "non-critical": 0, "bad": 0, "urgent": 0} {
		assert.Equal(t, want, row.ReminderInterval(level), level)
	}
}

func TestPipelineConfig_DeepCopyCalendarsAndSkip(t *testing.T) {
	cfg := types.PipelineConfig{Schedule: types.ScheduleConfig{Exclude: &types.ExclusionConfig{
		Calendars: []string{"company-shutdown"},
		Skip:      []types.DateRange{{From: "2026-12-24", To: "2027-01-02"}},
	}}}

	cp := cfg.DeepCopy()
	require.Equal(t, cfg.Schedule.Exclude, cp.Schedule.Exclude)
	cp.Schedule.Exclude.Calendars[0] = "mutated"
	cp.Schedule.Exclude.Skip[0].From = "mutated"
	assert.Equal(t, "company-shutdown", cfg.Schedule.Exclude.Calendars[0])
	assert.Equal(t, "2026-12-24", cfg.Schedule.Exclude.Skip[0].From)
}

func TestExclusionConfig_SkipNotSerialized(t *testing.T) {
	excl := types.ExclusionConfig{Calendars: []string{"public-holidays"}, Skip: []types.DateRange{{From: "2026-12-25", To: "2026-12-25"}}}
	data, err := json.Marshal(excl)
	require.NoError(t, err)
	assert.JSONEq(t, `{"calendars":["public-holidays"]}`, string(data))
	data, err = yaml.Marshal(excl)
	require.NoError(t, err)
	assert.Equal(t, "calendars:\n    - public-holidays\n", string(data))
}
