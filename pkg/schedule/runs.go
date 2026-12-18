package schedule

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/dwsmith1983/interlock/pkg/sla"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// ExpectedRuns returns a pipeline's expected runs, sorted by run key, with
// exclusions not applied: every cron run whose key period (as StartByTime
// describes it) overlaps [from, to), and every schedule.include date from
// from's date in schedule.timezone on. A cron firing at most once a local day
// gives daily keys, any other hourly keys. A fire starts the run of the
// period before the one holding it (schedule.period previous, the default)
// or of that period (current). StartBy is a run's earliest fire, or
// schedule.time on an include date. An invalid field is an error naming it.
func ExpectedRuns(cfg *types.PipelineConfig, from, to time.Time) ([]types.RunRecord, error) {
	s := cfg.Schedule
	if s.Cron == "" && (s.Include == nil || len(s.Include.Dates) == 0) {
		return nil, nil
	}
	loc, err := time.LoadLocation(s.Timezone)
	if err != nil {
		return nil, fmt.Errorf("schedule.timezone: %w", err)
	}
	if cfg.SLA != nil {
		if _, err := time.LoadLocation(cfg.SLA.Timezone); err != nil {
			return nil, fmt.Errorf("sla.timezone: %w", err)
		}
	}
	period := cmp.Or(s.Period, types.SchedulePeriodPrevious)
	if period != types.SchedulePeriodPrevious && period != types.SchedulePeriodCurrent {
		return nil, fmt.Errorf("schedule.period %q is not %q or %q", period, types.SchedulePeriodPrevious, types.SchedulePeriodCurrent)
	}

	var runs []types.RunRecord
	if s.Cron != "" {
		if runs, err = cronRuns(s.Cron, loc, period == types.SchedulePeriodPrevious, from, to); err != nil {
			return nil, err
		}
	}
	if s.Include != nil {
		if runs, err = appendIncludeRuns(runs, s.Include.Dates, s.Time, loc, from); err != nil {
			return nil, err
		}
	}
	slices.SortStableFunc(runs, func(a, b types.RunRecord) int { return strings.Compare(a.RunKey, b.RunKey) })
	runs = slices.CompactFunc(runs, func(a, b types.RunRecord) bool { return a.RunKey == b.RunKey })
	hash := scheduledFrom(cfg, period)
	for i := range runs {
		runs[i].ScheduledFrom = hash
		if err := setTimes(cfg, &runs[i], from); err != nil {
			return nil, err
		}
	}
	return runs, nil
}

// cronRuns returns the cron runs whose key period overlaps [from, to), with
// StartBy set. With previous, a key's fires are those in the first nonempty
// period after its own.
func cronRuns(expr string, loc *time.Location, previous bool, from, to time.Time) ([]types.RunRecord, error) {
	sched, err := ParseCron(expr)
	if err != nil {
		return nil, fmt.Errorf("schedule.cron: %w", err)
	}
	// From the day before from's date: on a fall-back at midnight, that
	// day's period can end after from.
	y, m, d := from.In(loc).Date()
	first := slot{day: time.Date(y, m, d-1, 0, 0, 0, 0, time.UTC), hour: -1}
	if !firesDaily(sched) {
		first.hour = 0
	}
	var runs []types.RunRecord
	for s := first; ; s = s.next() {
		start, end := s.bounds(loc)
		if !start.Before(to) {
			return runs, nil
		}
		if !start.Before(end) || !end.After(from) {
			continue
		}
		fires := s
		for n := s.next(); previous; n = n.next() {
			if start, end := n.bounds(loc); start.Before(end) {
				fires = n
				break
			}
		}
		if fire, ok := firstFire(sched, fires, loc); ok {
			runs = append(runs, types.RunRecord{RunKey: s.key(), StartBy: fire.UTC()})
		}
	}
}

// appendIncludeRuns appends the include dates on or after from's date in
// loc, each with StartBy at IncludeStartBy of clock (HH:MM) on that date, or
// zero without one.
func appendIncludeRuns(runs []types.RunRecord, dates []string, clock string, loc *time.Location, from time.Time) ([]types.RunRecord, error) {
	fromDate := from.In(loc).Format(dailyKeyLayout)
	for _, date := range dates {
		if _, err := time.Parse(dailyKeyLayout, date); err != nil {
			return nil, fmt.Errorf("schedule.include.dates: %w", err)
		}
		if date < fromDate {
			continue
		}
		rec := types.RunRecord{RunKey: date}
		if clock != "" {
			t, err := IncludeStartBy(date, clock, loc)
			if err != nil {
				return nil, fmt.Errorf("schedule.time: %w", err)
			}
			rec.StartBy = t.UTC()
		}
		runs = append(runs, rec)
	}
	return runs, nil
}

// setTimes sets rec's cutoff and, when sla.deadline fits its key, its SLA
// warning and breach, as the watchdog computes them for the key. now only
// anchors a deadline with no date, and every run key is a date.
func setTimes(cfg *types.PipelineConfig, rec *types.RunRecord, now time.Time) error {
	rec.CutoffAt = ResolveCutoffTime(cfg, rec.RunKey).UTC()
	if cfg.SLA == nil || cfg.SLA.Deadline == "" || !SLADeadlineFitsDate(cfg.SLA.Deadline, rec.RunKey) {
		return nil
	}
	breach, warning, err := sla.CalculateAbsoluteDeadline(ResolveSLADate(cfg, rec.RunKey),
		cfg.SLA.Deadline, cfg.SLA.ExpectedDuration, cfg.SLA.Timezone, now)
	if err != nil {
		return fmt.Errorf("sla for run %s: %w", rec.RunKey, err)
	}
	// Whole seconds, as the watchdog's RFC3339 strings of them carry.
	breach, warning = breach.UTC().Truncate(time.Second), warning.UTC().Truncate(time.Second)
	rec.SLABreachAt, rec.SLAWarningAt = &breach, &warning
	return nil
}

// scheduledFrom returns the first 16 hex characters of the SHA-256 of the
// config fields a run's times come from, with period resolved and the
// include dates sorted. Exclusions are not among them.
func scheduledFrom(cfg *types.PipelineConfig, period string) string {
	s := cfg.Schedule
	var inc types.InclusionConfig
	var trig types.TriggerCondition
	var slaCfg types.SLAConfig
	if s.Include != nil {
		inc = *s.Include
	}
	if s.Trigger != nil {
		trig = *s.Trigger
	}
	if cfg.SLA != nil {
		slaCfg = *cfg.SLA
	}
	dates := slices.Sorted(slices.Values(inc.Dates))
	sum := sha256.Sum256(fmt.Appendf(nil, "%q %q %q %q %q %q %d %q %d %q %q", s.Cron, s.Timezone, dates, s.Time, period,
		trig.Cutoff, trig.CutoffDayOffset, slaCfg.Deadline, slaCfg.DeadlineDayOffset, slaCfg.ExpectedDuration, slaCfg.Timezone))
	return hex.EncodeToString(sum[:8])
}
