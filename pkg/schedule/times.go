package schedule

import (
	"fmt"
	"strings"
	"time"
	// Embedded zone data, so ResolveTimezone loads zones on an image without zoneinfo.
	_ "time/tzdata"

	"github.com/dwsmith1983/interlock/pkg/sla"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// The time layouts of a daily and an hourly run key.
const (
	dailyKeyLayout  = "2006-01-02"
	hourlyKeyLayout = "2006-01-02T15"
)

// ResolveTimezone loads the time.Location for the given timezone name.
// Returns time.UTC if tz is empty or cannot be loaded. Configs from the
// config cache are validated, so a zone that does not load reaches the
// fallback only through an unvalidated read such as Store.GetConfig.
func ResolveTimezone(tz string) *time.Location {
	if tz == "" {
		return time.UTC
	}
	if loc, err := time.LoadLocation(tz); err == nil {
		return loc
	}
	return time.UTC
}

// ResolveSLADate returns the calendar date an absolute "HH:MM" SLA deadline
// falls on: the execution date plus sla.deadlineDayOffset days. Hourly ":MM"
// deadlines, composite hourly dates ("2006-01-02T15") and unparseable dates
// are returned unchanged.
func ResolveSLADate(cfg *types.PipelineConfig, date string) string {
	if cfg == nil || cfg.SLA == nil || cfg.SLA.DeadlineDayOffset == 0 {
		return date
	}
	if strings.HasPrefix(cfg.SLA.Deadline, ":") {
		return date
	}
	t, err := time.Parse("2006-01-02", date)
	if err != nil {
		return date
	}
	return t.AddDate(0, 0, cfg.SLA.DeadlineDayOffset).Format("2006-01-02")
}

// SLADeadlineFitsDate reports whether an sla.deadline applies to a run date: an
// hourly ":MM" deadline to "YYYY-MM-DDThh", a daily "HH:MM" one to
// "YYYY-MM-DD". A date of the other cadence has no absolute SLA.
func SLADeadlineFitsDate(deadline, date string) bool {
	return strings.HasPrefix(deadline, ":") == strings.Contains(date, "T")
}

// ResolveCutoffTime returns the instant schedule.trigger.cutoff falls on for
// runKey, in schedule.timezone (else sla.timezone, else UTC), as sla.CutoffAt
// computes it for a daily or an hourly key. It is the zero time when the key
// or cutoff does not parse, or without a cutoff (validation requires one, so
// only a config read without validation lacks it).
func ResolveCutoffTime(cfg *types.PipelineConfig, runKey string) time.Time {
	if cfg == nil || cfg.Schedule.Trigger == nil || cfg.Schedule.Trigger.Cutoff == "" {
		return time.Time{}
	}
	tz := cfg.Schedule.Timezone
	if tz == "" && cfg.SLA != nil {
		tz = cfg.SLA.Timezone
	}
	return sla.CutoffAt(runKey, cfg.Schedule.Trigger.Cutoff, cfg.Schedule.Trigger.CutoffDayOffset, ResolveTimezone(tz))
}

// StartByTime returns the first fire of the cron expression expr inside the
// period of runKey, read on the wall clock in loc, and true, or false when
// expr does not fire in that period. A daily key "YYYY-MM-DD" covers that
// local date (23 or 25 hours on a DST change), and an hourly key
// "YYYY-MM-DDThh" covers that local hour. Each fire is a wall time placed by
// sla.LocalInstant: a daily key's fire inside a spring-forward gap is at the
// gap's end, and a repeated fall-back time is at its first occurrence, once.
// A nonexistent hour (02 on a spring-forward day in New York) has no fire,
// and an hourly key skips fires inside a gap. Consecutive keys' periods tile
// the timeline with no gap or overlap, and the repeated hour belongs to the
// key of that hour. loc must be non-nil (use ResolveTimezone). An invalid
// cron or run key is an error.
func StartByTime(expr, runKey string, loc *time.Location) (time.Time, bool, error) {
	sched, err := ParseCron(expr)
	if err != nil {
		return time.Time{}, false, err
	}
	s, ok := parseSlot(runKey)
	if !ok {
		return time.Time{}, false, fmt.Errorf("run key %q is not YYYY-MM-DD or YYYY-MM-DDThh", runKey)
	}
	next, ok := firstFire(sched, s, loc)
	return next, ok, nil
}

// IncludeStartBy returns the instant schedule.time clock ("HH:MM") falls on
// the include date ("YYYY-MM-DD") in loc, placed by sla.LocalInstant: in a
// spring-forward gap at the gap's end, in a repeated hour at its first
// occurrence. A date or clock that does not parse is an error.
func IncludeStartBy(date, clock string, loc *time.Location) (time.Time, error) {
	t, err := time.Parse(dailyKeyLayout+" 15:04", date+" "+clock)
	if err != nil {
		return time.Time{}, err
	}
	return sla.LocalInstant(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), loc), nil
}

// slot is one run key's period: a local day, or a local hour of it.
type slot struct {
	day  time.Time // the local date, as midnight UTC
	hour int       // the local hour, or -1 for a daily key
}

// parseSlot reads a daily or an hourly run key.
func parseSlot(runKey string) (slot, bool) {
	if len(runKey) == len(hourlyKeyLayout) {
		t, err := time.Parse(hourlyKeyLayout, runKey)
		return slot{day: t.Truncate(24 * time.Hour), hour: t.Hour()}, err == nil
	}
	t, err := time.Parse(dailyKeyLayout, runKey)
	return slot{day: t, hour: -1}, err == nil
}

func (s slot) key() string {
	if s.hour < 0 {
		return s.day.Format(dailyKeyLayout)
	}
	return s.day.Add(time.Duration(s.hour) * time.Hour).Format(hourlyKeyLayout)
}

// bounds returns the slot's period in loc, as StartByTime describes it.
func (s slot) bounds(loc *time.Location) (start, end time.Time) {
	y, m, d := s.day.Date()
	if s.hour < 0 {
		return sla.LocalInstant(y, m, d, 0, 0, loc), sla.LocalInstant(y, m, d+1, 0, 0, loc)
	}
	return sla.LocalInstant(y, m, d, s.hour, 0, loc), sla.LocalInstant(y, m, d, s.hour+1, 0, loc)
}

// wallBounds returns the slot's period on the wall clock, as times in UTC.
func (s slot) wallBounds() (start, end time.Time) {
	if s.hour < 0 {
		return s.day, s.day.AddDate(0, 0, 1)
	}
	start = s.day.Add(time.Duration(s.hour) * time.Hour)
	return start, start.Add(time.Hour)
}

// next returns the slot of the same cadence that follows s.
func (s slot) next() slot {
	if s.hour < 0 || s.hour == 23 {
		return slot{s.day.AddDate(0, 0, 1), min(s.hour, 0)}
	}
	return slot{s.day, s.hour + 1}
}
