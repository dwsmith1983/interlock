// Package schedule reads a pipeline's schedule: it parses the cron, lists a
// pipeline's expected runs, finds the start-by and cutoff instants of a run
// key, and holds the SLA date rule and the check that a deadline's cadence
// fits a run key.
package schedule

import (
	"fmt"
	"math/bits"
	"strings"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/dwsmith1983/interlock/pkg/sla"
)

// ParseCron parses expr as a standard five-field cron expression (minute,
// hour, day of month, month, day of week) with robfig/cron's ParseStandard.
// ParseStandard also takes descriptors ("@daily", "@every 1h") and a "TZ=" or
// "CRON_TZ=" prefix; the field count rejects them. A field of only commas
// ("0 8 , * *") parses with no values and never fires, so it is rejected too.
func ParseCron(expr string) (*cron.SpecSchedule, error) {
	if len(strings.Fields(expr)) != 5 {
		return nil, fmt.Errorf("cron %q does not have five fields", expr)
	}
	// ParseStandard panics on a TZ prefix with no space after it, so this
	// check must run before it.
	if strings.HasPrefix(expr, "TZ=") || strings.HasPrefix(expr, "CRON_TZ=") {
		return nil, fmt.Errorf("cron %q has a time zone prefix", expr)
	}
	parsed, err := cron.ParseStandard(expr)
	if err != nil {
		return nil, fmt.Errorf("parse cron %q: %w", expr, err)
	}
	spec, ok := parsed.(*cron.SpecSchedule)
	if !ok {
		return nil, fmt.Errorf("cron %q is not a field schedule", expr)
	}
	if spec.Minute == 0 || spec.Hour == 0 || spec.Dom == 0 || spec.Month == 0 || spec.Dow == 0 {
		return nil, fmt.Errorf("cron %q has a field with no values", expr)
	}
	return spec, nil
}

// firstFire returns the instant of sched's first fire in slot s and true, or
// false when it does not fire there. sched runs on the wall clock in loc:
// each fire is a local time, placed by sla.LocalInstant. An hourly slot skips
// a fire whose time does not exist (inside a spring-forward gap): placed at
// the gap's end, it would start the hour's run before the hour's own fires.
func firstFire(sched *cron.SpecSchedule, s slot, loc *time.Location) (time.Time, bool) {
	start, end := s.wallBounds()
	// In UTC, which has no DST, Next walks the wall clock. It is strictly
	// after its argument, at whole seconds, and returns the zero time when
	// nothing fires within five years.
	for next := sched.Next(start.Add(-time.Second)); !next.IsZero() && next.Before(end); next = sched.Next(next) {
		at := sla.LocalInstant(next.Year(), next.Month(), next.Day(), next.Hour(), next.Minute(), loc)
		if s.hour < 0 || wallClock(at, loc).Equal(next) {
			return at, true
		}
	}
	return time.Time{}, false
}

// wallClock returns the wall time t reads in loc, as that time in UTC.
func wallClock(t time.Time, loc *time.Location) time.Time {
	w := t.In(loc)
	return time.Date(w.Year(), w.Month(), w.Day(), w.Hour(), w.Minute(), w.Second(), 0, time.UTC)
}

// starBit marks a field written as "*" in robfig/cron's bit sets.
const starBit = 1 << 63

// firesDaily reports whether sched fires at most once a local day: its minute
// and hour fields each hold exactly one value.
func firesDaily(sched *cron.SpecSchedule) bool {
	return bits.OnesCount64(sched.Minute&^starBit) == 1 && bits.OnesCount64(sched.Hour&^starBit) == 1
}
