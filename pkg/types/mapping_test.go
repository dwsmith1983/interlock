package types_test

import (
	"encoding/json"
	"testing"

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
