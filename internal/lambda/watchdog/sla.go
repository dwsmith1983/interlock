package watchdog

import (
	"context"
	"errors"
	"fmt"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// The run date window around now, for RUN# rows and first sensor arrivals:
// wide enough for any timezone and a deadlineDayOffset or cutoffDayOffset up
// to 7. The breach time (or the cutoff) decides what is still due.
const (
	runKeysDaysBack  = 8
	runKeysDaysAhead = 2
)

// slaScheduleLead is how long before a run date's warning its schedules are
// created. It bounds the CreateSchedule calls per pass, and a config change
// reaches every date whose schedules do not exist yet.
const slaScheduleLead = 6 * time.Hour

// scheduleSLAAlerts proactively creates EventBridge Scheduler entries for
// every expected run date (RUN# row) of each pipeline with an sla.deadline,
// once the date's warning is at most slaScheduleLead away. A pipeline whose
// RUN# rows cannot be read is skipped and its error returned.
func scheduleSLAAlerts(ctx context.Context, d *lambda.Deps) error {
	if d.Scheduler == nil {
		return nil
	}
	if lambda.SkipScheduler() {
		d.Logger.Info("SKIP_SCHEDULER set, no-op proactive SLA scheduling")
		return nil
	}

	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}

	now := d.Now()
	from := now.UTC().AddDate(0, 0, -runKeysDaysBack).Format("2006-01-02")
	to := now.UTC().AddDate(0, 0, runKeysDaysAhead).Format("2006-01-02")

	var errs []error
	for id, cfg := range configs {
		// A relative-only SLA (maxDuration) has no absolute deadline to schedule.
		if cfg.SLA == nil || cfg.SLA.Deadline == "" {
			continue
		}

		// Strongly consistent, so a run that reconciliation deleted this pass
		// gets no new schedules.
		runs, err := d.Store.ListRunsConsistent(ctx, id, from, to)
		if err != nil {
			d.Logger.Error("run key lookup failed in SLA scheduling", "pipelineId", id, "error", err)
			errs = append(errs, err)
			continue
		}
		if len(runs) == 0 {
			d.Logger.Debug("no RUN# rows in range, no proactive SLA alerts", "pipelineId", id)
			continue
		}

		for _, run := range runs {
			key := run.RunKey
			if !lambda.SLADeadlineFitsDate(cfg.SLA.Deadline, key) || lambda.IsExcludedDate(cfg, key) {
				continue
			}
			scheduleSLAForDate(ctx, d, id, cfg, key, now)
		}
	}
	return errors.Join(errs...)
}

// scheduleSLAForDate ensures the warning and breach schedules for one run
// date, unless its warning is more than slaScheduleLead away, it is a dry run
// (skipDryRun), the date has an SLA verdict, its run has finished or its breach
// has passed.
func scheduleSLAForDate(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, date string, now time.Time) {
	scheduleID := lambda.ResolveScheduleID(cfg)
	calc, err := lambda.HandleSLACalculate(lambda.SLAMonitorInput{
		PipelineID:       id,
		ScheduleID:       scheduleID,
		Date:             lambda.ResolveSLADate(cfg, date),
		Deadline:         cfg.SLA.Deadline,
		ExpectedDuration: cfg.SLA.ExpectedDuration,
		Timezone:         cfg.SLA.Timezone,
	}, now)
	if err != nil {
		d.Logger.Error("SLA calculate failed", "pipelineId", id, "date", date, "error", err)
		return
	}
	// A passed breach needs no schedules, so a past row costs no reads.
	breachAt, _ := time.Parse(time.RFC3339, calc.BreachAt)
	if !breachAt.IsZero() && !breachAt.After(now) {
		return
	}
	// Not due yet, so no reads either. A warning that does not parse is not
	// held back: CreateSchedule rejects it and the error is logged.
	warningAt, warnErr := time.Parse(time.RFC3339, calc.WarningAt)
	if warnErr == nil && warningAt.After(now.Add(slaScheduleLead)) {
		return
	}

	if skipDryRun(ctx, d, cfg, id, date) {
		return
	}
	tr, err := d.Store.GetTrigger(ctx, id, scheduleID, date)
	if err != nil {
		d.Logger.Warn("trigger lookup failed in SLA scheduling", "pipelineId", id, "date", date, "error", err)
		return
	}
	if over, _ := lambda.SLAAlertsOver(ctx, d, tr, id, scheduleID, date); over {
		return
	}

	// A warning at or before now has fired already (or is due): a
	// schedule with a past at() would fire it again.
	toCreate := calc
	if warnErr == nil && !warningAt.After(now) {
		toCreate.WarningAt = ""
	}
	if err := lambda.CreateSLASchedules(ctx, d, id, scheduleID, date, cfg.SLA, toCreate, true); err != nil {
		d.Logger.Error("create SLA schedule failed",
			"pipelineId", id, "date", date, "error", err)
		return
	}
	d.Logger.Info("proactive SLA schedules ensured",
		"pipelineId", id, "date", date,
		"warningAt", calc.WarningAt, "breachAt", calc.BreachAt)
}

// skipDryRun reports whether the SLA checks pass over the date: it is a dry run
// (lambda.IsDryRun), or whether it started could not be read, which is logged
// and left to the next pass.
func skipDryRun(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, id, date string) bool {
	dryRun, err := lambda.IsDryRun(ctx, d, cfg, id, date)
	if err != nil {
		d.Logger.Warn("trigger lookup failed for a dry-run pipeline, date skipped", "pipelineId", id, "date", date, "error", err)
	}
	return err != nil || dryRun
}
