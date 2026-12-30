package watchdog

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	pkgsla "github.com/dwsmith1983/interlock/pkg/sla"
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

// slaLookback is how long after its breach time a date's breach may still be
// sent, which keeps each pass's reads to the dates near their breach.
const slaLookback = 24 * time.Hour

// slaKind is one SLA kind's alert types, marker prefix and the name of the
// time its action hints give.
type slaKind struct {
	warning, breach types.EventDetailType
	markerPrefix    string
	breachName      string
}

var relativeSLA = slaKind{types.EventRelativeSLAWarning, types.EventRelativeSLABreach, "relative-", "relative breach time"}

// checkSLAs sends each pipeline's relative SLA alerts once per run date
// (sendSLAAlert): RELATIVE_SLA_WARNING and RELATIVE_SLA_BREACH at the times
// the date's first sensor arrival and sla.maxDuration give, for run dates from
// runKeysDaysBack to runKeysDaysAhead in UTC. Calendar-excluded dates get none.
// The failed arrival queries are returned, joined.
func checkSLAs(ctx context.Context, d *lambda.Deps) error {
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}
	now := d.Now()
	var errs []error
	for id, cfg := range configs {
		if err := relativeAlerts(ctx, d, id, cfg, now); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// relativeAlerts sends the relative SLA alerts of id's first sensor arrivals
// when its config has sla.maxDuration. A failed arrival query is logged and
// returned.
func relativeAlerts(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, now time.Time) error {
	if cfg.SLA == nil || cfg.SLA.MaxDuration == "" {
		return nil
	}
	const keyPrefix = "first-sensor-arrival#"
	from := keyPrefix + now.UTC().AddDate(0, 0, -runKeysDaysBack).Format("2006-01-02")
	to := keyPrefix + now.UTC().AddDate(0, 0, runKeysDaysAhead).Format("2006-01-02")
	arrivals, err := d.Store.GetSensorsBetween(ctx, id, from, to)
	if err != nil {
		d.Logger.Error("first-sensor-arrival lookup failed", "pipelineId", id, "error", err)
		return err
	}
	for _, key := range slices.Sorted(maps.Keys(arrivals)) {
		date := strings.TrimPrefix(key, keyPrefix)
		if !lambda.IsValidExecutionDate(date) {
			d.Logger.Warn("skipping malformed first-sensor-arrival key", "pipelineId", id, "key", key)
			continue
		}
		arrivedAt, ok := arrivals[key]["arrivedAt"].(string)
		if !ok || arrivedAt == "" {
			d.Logger.Warn("first-sensor-arrival row has no arrivedAt, date skipped", "pipelineId", id, "date", date)
			continue
		}
		if lambda.IsExcludedDate(cfg, date) {
			continue
		}
		breachAt, warningAt, err := pkgsla.CalculateRelativeDeadline(arrivedAt, cfg.SLA.MaxDuration, cfg.SLA.ExpectedDuration)
		if err != nil {
			d.Logger.Warn("relative SLA deadline failed", "pipelineId", id, "date", date, "error", err)
			continue
		}
		breach, due := dueSLAAlert(warningAt, breachAt, now)
		if !due {
			continue
		}
		detail := map[string]interface{}{
			"maxDuration":     cfg.SLA.MaxDuration,
			"sensorArrivalAt": arrivedAt,
			"breachAt":        breachAt.UTC().Format(time.RFC3339),
		}
		word := "breach"
		if !breach {
			word = "warning"
			detail["expectedDuration"] = cfg.SLA.ExpectedDuration
			detail["warningAt"] = warningAt.UTC().Format(time.RFC3339)
		}
		sendSLAAlert(ctx, d, cfg, id, date, relativeSLA, breach, breachAt,
			fmt.Sprintf("relative SLA %s for %s on %s", word, id, date), detail)
	}
	return nil
}

// dueSLAAlert picks a date's one alert for this pass: the warning from its
// time until the breach, then the breach until slaLookback after it. A
// warning at or after its breach is dropped. due is false when neither is.
func dueSLAAlert(warningAt, breachAt, now time.Time) (breach, due bool) {
	switch {
	case breachAt.IsZero() || now.Sub(breachAt) > slaLookback:
		return false, false
	case !now.Before(breachAt):
		return true, true
	case !warningAt.IsZero() && warningAt.Before(breachAt) && !now.Before(warningAt):
		return false, true
	}
	return false, false
}

// sendSLAAlert publishes the kind's warning or breach for id's date, unless
// the date is a dry run (skipDryRun), its marker shows the alert went out, or
// a run of the date succeeded by the breach time: its trigger row's
// firstCompletedAt is at or before breachAt, so a success between the warning
// time and the breach sends no warning either. The detail gets the row's status
// ("not started" without a row), the source and the action hint. The marker
// is written after a successful publish only, so a failed publish is retried
// on the next pass. A failed read skips the date for this pass.
func sendSLAAlert(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, id, date string, kind slaKind, breach bool, breachAt time.Time, msg string, detail map[string]interface{}) {
	if skipDryRun(ctx, d, cfg, id, date) {
		return
	}
	event, marker := kind.warning, kind.markerPrefix+"sla-warning-check#"+date
	detail["actionHint"] = "no run of this date has succeeded yet, check it before the " + kind.breachName
	if breach {
		event, marker = kind.breach, kind.markerPrefix+"sla-breach-check#"+date
		detail["actionHint"] = "no run of this date succeeded by the " + kind.breachName
	}
	sent, err := d.Store.GetSensorData(ctx, id, marker)
	if err != nil {
		d.Logger.Error("SLA alert marker lookup failed", "pipelineId", id, "date", date, "dedupKey", marker, "error", err)
		return
	}
	if sent != nil {
		return
	}
	scheduleID := lambda.ResolveScheduleID(cfg)
	tr, err := d.Store.GetTrigger(ctx, id, scheduleID, date)
	if err != nil {
		d.Logger.Warn("trigger lookup failed in SLA check", "pipelineId", id, "date", date, "error", err)
		return
	}
	detail["status"] = "not started"
	if tr != nil {
		detail["status"] = tr.Status
		if succeededBy(d, tr, breachAt) {
			return
		}
	}
	detail["source"] = "watchdog"
	if err := lambda.PublishEvent(ctx, d, string(event), id, scheduleID, date, msg, detail); err != nil {
		d.Logger.Warn("failed to publish SLA alert", "alertType", event, "pipelineId", id, "date", date, "error", err)
		return // no marker, so the next pass retries
	}
	if err := d.Store.WriteSensor(ctx, id, marker, map[string]interface{}{"alerted": "true"}); err != nil {
		d.Logger.Warn("failed to write SLA alert marker", "pipelineId", id, "date", date, "dedupKey", marker, "error", err)
	}
	d.Logger.Info("sent SLA alert", "alertType", event, "pipelineId", id, "schedule", scheduleID, "date", date,
		"breachAt", breachAt.UTC().Format(time.RFC3339))
}

// succeededBy reports whether tr's firstCompletedAt is at or before at. One
// that does not parse logs a WARN and counts as no success, so the alert goes
// out.
func succeededBy(d *lambda.Deps, tr *types.ControlRecord, at time.Time) bool {
	if tr.FirstCompletedAt == "" {
		return false
	}
	done, err := time.Parse(time.RFC3339, tr.FirstCompletedAt)
	if err != nil {
		d.Logger.Warn("trigger row firstCompletedAt does not parse, counted as no success",
			"pk", tr.PK, "sk", tr.SK, "firstCompletedAt", tr.FirstCompletedAt, "error", err)
		return false
	}
	return !done.After(at)
}
