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

// firstFire returns the first fire of sched in [start, end) and true, or
// false when it does not fire there. sched is read in start's location.
func firstFire(sched *cron.SpecSchedule, start, end time.Time) (time.Time, bool) {
	// Next is strictly after its argument, at whole seconds. It returns the
	// zero time when nothing fires within five years.
	next := sched.Next(start.Add(-time.Second))
	if next.IsZero() || !next.Before(end) {
		return time.Time{}, false
	}
	return next, true
}

// starBit marks a field written as "*" in robfig/cron's bit sets.
const starBit = 1 << 63

// firesDaily reports whether sched fires at most once a local day: its minute
// and hour fields each hold exactly one value.
func firesDaily(sched *cron.SpecSchedule) bool {
	return bits.OnesCount64(sched.Minute&^starBit) == 1 && bits.OnesCount64(sched.Hour&^starBit) == 1
}
