package watchdog

import (
	"cmp"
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

var (
	deadlineSLA = slaKind{types.EventSLAWarning, types.EventSLABreach, "", "breach time"}
	relativeSLA = slaKind{types.EventRelativeSLAWarning, types.EventRelativeSLABreach, "relative-", "relative breach time"}
)

// checkSLAs sends each pipeline's SLA alerts once per run date and kind
// (sendSLAAlert): SLA_WARNING and SLA_BREACH at the times of the date's RUN#
// row (deadlineAlerts), and RELATIVE_SLA_WARNING and RELATIVE_SLA_BREACH at
// the times the date's first sensor arrival and sla.maxDuration give, for run
// dates from runKeysDaysBack to runKeysDaysAhead in UTC. Calendar-excluded
// dates get none. The failed RUN# and arrival queries are returned, joined.
func checkSLAs(ctx context.Context, d *lambda.Deps) error {
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}
	now := d.Now()
	var errs []error
	for id, cfg := range configs {
		if err := deadlineAlerts(ctx, d, id, cfg, now); err != nil {
			errs = append(errs, err)
		}
		if err := relativeAlerts(ctx, d, id, cfg, now); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// deadlineAlerts sends the deadline SLA alerts of id's RUN# rows, at the
// times lambda.RunSLATimes gives (the config's for a row written by hand).
// Every pipeline's rows are read, with or without sla.deadline in its config,
// since a started run keeps the SLA its row holds. A row with a warning and no
// breach logs a WARN and gets none. A failed RUN# query is logged and
// returned.
func deadlineAlerts(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, now time.Time) error {
	from := now.UTC().AddDate(0, 0, -runKeysDaysBack).Format("2006-01-02")
	to := now.UTC().AddDate(0, 0, runKeysDaysAhead).Format("2006-01-02")
	// Strongly consistent, so a run that reconciliation deleted this pass
	// gets no alert.
	runs, err := d.Store.ListRunsConsistent(ctx, id, from, to)
	if err != nil {
		d.Logger.Error("run key lookup failed in SLA check", "pipelineId", id, "error", err)
		return err
	}
	for i := range runs {
		date := runs[i].RunKey
		if lambda.IsExcludedDate(cfg, date) {
			continue
		}
		warningAt, breachAt, _, err := lambda.RunSLATimes(cfg, &runs[i], date, now)
		if err != nil {
			d.Logger.Error("SLA calculate failed", "pipelineId", id, "date", date, "error", err)
			continue
		}
		if breachAt.IsZero() && !warningAt.IsZero() {
			d.Logger.Warn("RUN# row has an SLA warning and no breach, no SLA alerts",
				"pipelineId", id, "date", date, "warningAt", warningAt.Format(time.RFC3339))
			continue
		}
		breach, due := dueSLAAlert(warningAt, breachAt, now)
		if !due {
			continue
		}
		event := deadlineSLA.warning
		if breach {
			event = deadlineSLA.breach
		}
		detail := map[string]interface{}{"breachAt": breachAt.UTC().Format(time.RFC3339)}
		if cfg.SLA != nil && cfg.SLA.Deadline != "" {
			detail["deadline"] = cfg.SLA.Deadline
			detail["timezone"] = cmp.Or(cfg.SLA.Timezone, "UTC")
		}
		sendSLAAlert(ctx, d, cfg, id, date, deadlineSLA, breach, breachAt, fmt.Sprintf("pipeline %s: %s", id, event), detail)
	}
	return nil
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
