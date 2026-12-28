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
// every expected run date (RUN# row) of each pipeline, at the times
// lambda.RunSLATimes gives for the row, once the date's warning is at most
// slaScheduleLead away. Every pipeline's rows are read, with or without
// sla.deadline in its config, since a started run keeps the SLA its row holds.
// A pipeline whose RUN# rows cannot be read is skipped and its error returned.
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

		for i := range runs {
			if lambda.IsExcludedDate(cfg, runs[i].RunKey) {
				continue
			}
			scheduleSLAForDate(ctx, d, id, cfg, &runs[i], now)
		}
	}
	return errors.Join(errs...)
}

// scheduleSLAForDate ensures the warning and breach schedules for one run at
// the row's SLA times (lambda.RunSLATimes: the config's for a row written by
// hand), unless the run has no breach time or it has passed, the earlier of
// its warning and breach is more than slaScheduleLead away, it is a dry run
// (skipDryRun), the date has an SLA verdict or its run has finished. A row
// with a warning and no breach logs a WARN and gets none. A warning at or
// before now, or after the breach, is left out. Both alerts carry the config's
// deadline text, if any, and the run's breach time.
func scheduleSLAForDate(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, run *types.RunRecord, now time.Time) {
	date := run.RunKey
	warningAt, breachAt, fromRow, err := lambda.RunSLATimes(cfg, run, date, now)
	if err != nil {
		d.Logger.Error("SLA calculate failed", "pipelineId", id, "date", date, "error", err)
		return
	}
	// A warning with no breach to warn of is a row written wrong.
	if breachAt.IsZero() && !warningAt.IsZero() {
		d.Logger.Warn("RUN# row has an SLA warning and no breach, no SLA schedules",
			"pipelineId", id, "date", date, "warningAt", warningAt.Format(time.RFC3339))
		return
	}
	// No breach, or a passed one, needs no schedules, so a past row costs no reads.
	if breachAt.IsZero() || !breachAt.After(now) {
		return
	}
	if !fromRow {
		d.Logger.Debug("RUN# row written by hand, SLA times from the config", "pipelineId", id, "date", date)
	}
	// Not due yet, so no reads either. The lead counts from the earlier of
	// the warning and the breach.
	lead := warningAt
	if lead.IsZero() || lead.After(breachAt) {
		lead = breachAt
	}
	if lead.After(now.Add(slaScheduleLead)) {
		return
	}

	scheduleID := lambda.ResolveScheduleID(cfg)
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

	// RFC3339 in UTC: the strings equal those lambda.HandleSLACalculate gave,
	// so an entry created before has the same expression and payload, and a
	// create on its name conflicts and keeps it. A warning at or before now
	// has fired already (or is due): a schedule with a past at() would fire it
	// again. A warning after its breach is left out, as fire-alert drops it.
	calc := lambda.SLAMonitorOutput{BreachAt: breachAt.UTC().Format(time.RFC3339)}
	if warningAt.After(now) && !warningAt.After(breachAt) {
		calc.WarningAt = warningAt.UTC().Format(time.RFC3339)
	}
	if err := lambda.CreateSLASchedules(ctx, d, id, scheduleID, date, cfg.SLA, calc, true); err != nil {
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
