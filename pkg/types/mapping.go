package types

import (
	"encoding/json"
	"fmt"
)

// Mapping is the operations-owned mapping row; this release reads its shared
// skip calendars. Terraform validates it; Go trusts it.
type Mapping struct {
	Calendars map[string][]DateRange `json:"calendars,omitempty"`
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
