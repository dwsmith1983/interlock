package types

import (
	"encoding/json"
	"fmt"
	"time"
)

// Mapping is the operations-owned mapping row: shared skip calendars, each
// pipeline's criticality level and each level's settings. Terraform validates
// it and writes every level's effective settings; Go trusts it.
type Mapping struct {
	Calendars map[string][]DateRange   `json:"calendars,omitempty"`
	Pipelines map[string]PipelineLevel `json:"pipelines,omitempty"`
	Levels    map[string]LevelConfig   `json:"levels,omitempty"`
}

// DateRange is an inclusive range of YYYY-MM-DD dates.
type DateRange struct {
	From string `json:"from"`
	To   string `json:"to"`
}

// UnmarshalJSON decodes a "YYYY-MM-DD" string (one day) or {from, to}.
func (r *DateRange) UnmarshalJSON(data []byte) error {
	var day string
	if json.Unmarshal(data, &day) == nil {
		*r = DateRange{From: day, To: day}
		return nil
	}
	type plain DateRange
	if err := json.Unmarshal(data, (*plain)(r)); err != nil {
		return fmt.Errorf("date range must be \"YYYY-MM-DD\" or {from, to}: %w", err)
	}
	return nil
}

// Contains reports whether date (YYYY-MM-DD) is in the range; the fixed-width
// form makes a string compare a date compare.
func (r DateRange) Contains(date string) bool { return r.From <= date && date <= r.To }

// PipelineLevel is one pipeline's mapping entry.
type PipelineLevel struct {
	Criticality string `json:"criticality"`
}

// LevelConfig is one level's settings; Reminder is "<n>m", "<n>h" or "none".
type LevelConfig struct {
	Reminder string `json:"reminder"`
}

// The four criticality levels.
const (
	LevelCritical    = "critical"
	LevelHigh        = "high"
	LevelLow         = "low"
	LevelNonCritical = "non-critical"
)

// Criticality returns the pipeline's level. A nil mapping, a missing entry
// and a missing or unknown level give LevelCritical, so a gap pages.
func (m *Mapping) Criticality(pipelineID string) string {
	if m == nil {
		return LevelCritical
	}
	if level := m.Pipelines[pipelineID].Criticality; isLevel(level) {
		return level
	}
	return LevelCritical
}

func isLevel(level string) bool {
	switch level {
	case LevelCritical, LevelHigh, LevelLow, LevelNonCritical:
		return true
	}
	return false
}

// Reminds reports whether an open problem at level is reminded about: false
// only when the level's reminder is exactly "none". A nil mapping, a missing
// level and any other value give true, so a gap keeps the problem open.
func (m *Mapping) Reminds(level string) bool {
	return m == nil || m.Levels[level].Reminder != "none"
}

// ReminderInterval is the level's reminder ("<n>m" or "<n>h", which Terraform
// validates) as a duration. A nil mapping, a missing level and a value that
// does not parse, none included, give 0.
func (m *Mapping) ReminderInterval(level string) time.Duration {
	if m == nil {
		return 0
	}
	d, err := time.ParseDuration(m.Levels[level].Reminder)
	if err != nil || d < 0 {
		return 0
	}
	return d
}
