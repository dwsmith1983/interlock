package lambda

import (
	"os"
	"slices"
	"strconv"
	"time"

	"github.com/dwsmith1983/interlock/pkg/schedule"
	pkgsla "github.com/dwsmith1983/interlock/pkg/sla"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// ScheduleIDs are the schedule ids ResolveScheduleID can return. A pipeline
// whose schedule changed from cron to include or back can have TRIGGER# rows
// and SLA schedules under both.
var ScheduleIDs = []string{"cron", "stream"}

// ResolveScheduleID returns "cron" if the pipeline uses a cron schedule,
// otherwise returns "stream".
func ResolveScheduleID(cfg *types.PipelineConfig) string {
	if cfg.Schedule.Cron != "" {
		return "cron"
	}
	return "stream"
}

// ResolveSLADate is schedule.ResolveSLADate: the date an absolute "HH:MM"
// SLA deadline falls on.
func ResolveSLADate(cfg *types.PipelineConfig, date string) string {
	return schedule.ResolveSLADate(cfg, date)
}

// SLADeadlineFitsDate is schedule.SLADeadlineFitsDate: whether an
// sla.deadline applies to a run date of its cadence.
func SLADeadlineFitsDate(deadline, date string) bool {
	return schedule.SLADeadlineFitsDate(deadline, date)
}

// ResolveCutoffTime is schedule.ResolveCutoffTime: the instant
// schedule.trigger.cutoff falls on for runKey, or zero without a cutoff.
func ResolveCutoffTime(cfg *types.PipelineConfig, runKey string) time.Time {
	return schedule.ResolveCutoffTime(cfg, runKey)
}

// RunCutoffAt returns the cutoff of runKey's run. A RUN# row the schedule
// wrote (ScheduledFrom set) gives its own CutoffAt, with fromRow true, so a
// run keeps the cutoff it was scheduled with. A zero CutoffAt there means the
// config had no cutoff. With no row (run nil) or a row written by hand it is
// ResolveCutoffTime of the current config, with fromRow false.
func RunCutoffAt(cfg *types.PipelineConfig, run *types.RunRecord, runKey string) (at time.Time, fromRow bool) {
	if run != nil && run.ScheduledFrom != "" {
		return run.CutoffAt, true
	}
	return ResolveCutoffTime(cfg, runKey), false
}

// RunSLATimes returns the SLA warning and breach of runKey's run, in UTC. A
// RUN# row the schedule wrote (ScheduledFrom set) gives its own SLAWarningAt
// and SLABreachAt, with fromRow true, so a started run keeps the SLA it was
// scheduled with after sla changes or is removed. A nil time there is a zero
// one: the config had no SLA for the run, or the row holds no warning. With no
// row (run nil) or a row written by hand the times come from the current
// config's sla.deadline, with fromRow false, and are zero without one or when
// it is not of runKey's cadence (SLADeadlineFitsDate). The error is the
// deadline calculation's.
func RunSLATimes(cfg *types.PipelineConfig, run *types.RunRecord, runKey string, now time.Time) (warningAt, breachAt time.Time, fromRow bool, err error) {
	if run != nil && run.ScheduledFrom != "" {
		if run.SLAWarningAt != nil {
			warningAt = run.SLAWarningAt.UTC()
		}
		if run.SLABreachAt != nil {
			breachAt = run.SLABreachAt.UTC()
		}
		return warningAt, breachAt, true, nil
	}
	if cfg == nil || cfg.SLA == nil || cfg.SLA.Deadline == "" || !SLADeadlineFitsDate(cfg.SLA.Deadline, runKey) {
		return time.Time{}, time.Time{}, false, nil
	}
	breach, warning, err := pkgsla.CalculateAbsoluteDeadline(ResolveSLADate(cfg, runKey),
		cfg.SLA.Deadline, cfg.SLA.ExpectedDuration, cfg.SLA.Timezone, now)
	if err != nil {
		return time.Time{}, time.Time{}, false, err
	}
	return warning.UTC(), breach.UTC(), false, nil
}

// CutoffPassed reports whether runKey's cutoff is set and now is at or after it.
func CutoffPassed(cfg *types.PipelineConfig, runKey string, now time.Time) bool {
	cutoff := ResolveCutoffTime(cfg, runKey)
	return !cutoff.IsZero() && !now.Before(cutoff)
}

// IncludeStartBy is schedule.IncludeStartBy: the instant schedule.time falls
// on an include date in loc.
func IncludeStartBy(date, clock string, loc *time.Location) (time.Time, error) {
	return schedule.IncludeStartBy(date, clock, loc)
}

// ResolveTriggerLockTTL returns how long after a run's latest attempt its
// trigger row's stale deadline (staleAt) falls: the SFN_TIMEOUT_SECONDS env
// var plus a 30-minute buffer. Defaults to 4h30m if the env var is not set or
// invalid.
func ResolveTriggerLockTTL() time.Duration {
	s := os.Getenv("SFN_TIMEOUT_SECONDS")
	if s == "" {
		return DefaultTriggerLockTTL
	}
	sec, err := strconv.Atoi(s)
	if err != nil || sec <= 0 {
		return DefaultTriggerLockTTL
	}
	return time.Duration(sec)*time.Second + TriggerLockBuffer
}

// ExpectedRuns is schedule.ExpectedRuns without the runs whose dates
// schedule.exclude drops (weekends, dates, calendars).
func ExpectedRuns(cfg *types.PipelineConfig, from, to time.Time) ([]types.RunRecord, error) {
	runs, err := schedule.ExpectedRuns(cfg, from, to)
	if err != nil {
		return nil, err
	}
	return slices.DeleteFunc(runs, func(r types.RunRecord) bool { return IsExcludedDate(cfg, r.RunKey) }), nil
}
