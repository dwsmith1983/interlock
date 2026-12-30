package watchdog

import (
	"context"
	"fmt"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// maxOverdueAfter bounds a TRIGGER# row's overdueAfter, in seconds. A larger
// value is a hand edit: it is logged and the row is skipped.
const maxOverdueAfter = 7 * 24 * 60 * 60

// detectOverdueRuns publishes RUN_OVERDUE for each RUNNING trigger row past
// its startedAt plus overdueAfter whose run no SLA is watching (slaWatched),
// once per startedAt: the run-overdue#<date> marker holds the startedAt
// alerted for, and is written only after a successful publish. The index copy
// can lag, so a due row is read again first and skipped when gone, finished
// or started again. A run that started is never a dry run (lambda.IsDryRun).
// A row whose date is not a run date (WARN), a pipeline with no config and a
// calendar-excluded date are skipped, and a failed read skips the row for this
// pass.
func detectOverdueRuns(ctx context.Context, d *lambda.Deps) error {
	triggers, err := d.Store.ListRunningTriggers(ctx)
	if err != nil {
		return err
	}
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}
	now := d.Now()
	for _, tr := range triggers {
		if at, ok := overdueAt(d, tr); !ok || now.Before(at) {
			continue
		}
		id, schedule, date, err := parseTriggerRecord(tr)
		if err != nil {
			d.Logger.Warn("skipping unparseable trigger", "pk", tr.PK, "sk", tr.SK, "error", err)
			continue
		}
		if !lambda.IsValidExecutionDate(date) {
			d.Logger.Warn("skipping trigger with a malformed date", "pk", tr.PK, "sk", tr.SK)
			continue
		}
		cfg := configs[id]
		if cfg == nil || lambda.IsExcludedDate(cfg, date) {
			continue
		}
		cur, err := d.Store.GetTrigger(ctx, id, schedule, date)
		if err != nil {
			d.Logger.Error("failed to read overdue trigger", "pipelineId", id, "schedule", schedule, "date", date, "error", err)
			continue
		}
		if cur == nil || cur.Status != types.TriggerStatusRunning || cur.StartedAt != tr.StartedAt {
			continue
		}
		at, ok := overdueAt(d, *cur)
		if !ok || now.Before(at) {
			continue
		}
		if watched, ok := slaWatched(ctx, d, cfg, cur, id, schedule, date, now); ok && !watched {
			alertOverdue(ctx, d, cur, id, schedule, date, at)
		}
	}
	return nil
}

// overdueAt is startedAt plus overdueAfter seconds. ok is false without a
// startedAt that parses or with overdueAfter outside 1 to maxOverdueAfter.
func overdueAt(d *lambda.Deps, tr types.ControlRecord) (time.Time, bool) {
	if tr.StartedAt == "" || tr.OverdueAfter <= 0 {
		return time.Time{}, false
	}
	if tr.OverdueAfter > maxOverdueAfter {
		d.Logger.Warn("trigger row overdueAfter above the bound, row skipped",
			"pk", tr.PK, "sk", tr.SK, "overdueAfter", tr.OverdueAfter, "max", maxOverdueAfter)
		return time.Time{}, false
	}
	started, err := time.Parse(time.RFC3339, tr.StartedAt)
	if err != nil {
		d.Logger.Warn("trigger row startedAt does not parse, row skipped", "pk", tr.PK, "sk", tr.SK, "error", err)
		return time.Time{}, false
	}
	return started.Add(time.Duration(tr.OverdueAfter) * time.Second), true
}

// slaWatched reports whether an SLA still watches the date's run: its SLA
// alerts are not over (lambda.SLAAlertsOver, so no verdict for a RUNNING row)
// and the config has sla.maxDuration or lambda.RunSLATimes gives a breach
// time. ok is false when the RUN# row could not be read or its times not
// worked out, which is logged.
func slaWatched(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, tr *types.ControlRecord, id, schedule, date string, now time.Time) (watched, ok bool) {
	if over, _ := lambda.SLAAlertsOver(ctx, d, tr, id, schedule, date); over {
		return false, true
	}
	if cfg.SLA != nil && cfg.SLA.MaxDuration != "" {
		return true, true
	}
	run, err := d.Store.GetRun(ctx, id, date)
	if err != nil {
		d.Logger.Error("RUN# row read failed in overdue check", "pipelineId", id, "date", date, "error", err)
		return false, false
	}
	_, breachAt, _, err := lambda.RunSLATimes(cfg, run, date, now)
	if err != nil {
		d.Logger.Error("SLA calculate failed in overdue check", "pipelineId", id, "date", date, "error", err)
		return false, false
	}
	return !breachAt.IsZero(), true
}

// alertOverdue publishes RUN_OVERDUE, overdue since at, unless the
// run-overdue#<date> marker holds tr's startedAt, then writes the marker. A
// failed marker read or publish leaves it for the next pass.
func alertOverdue(ctx context.Context, d *lambda.Deps, tr *types.ControlRecord, id, schedule, date string, at time.Time) {
	key := "run-overdue#" + date
	marker, err := d.Store.GetSensorData(ctx, id, key)
	if err != nil {
		d.Logger.Error("dedup marker lookup failed for overdue check", "pipelineId", id, "date", date, "dedupKey", key, "error", err)
		return
	}
	if marker != nil && marker["startedAt"] == tr.StartedAt {
		return
	}
	after := time.Duration(tr.OverdueAfter) * time.Second
	detail := map[string]interface{}{
		"source":       "watchdog",
		"startedAt":    tr.StartedAt,
		"overdueAfter": after.String(),
		"overdueAt":    at.UTC().Format(time.RFC3339),
		"status":       tr.Status,
		"actionHint":   "run is past its expected runtime and no SLA is watching it",
	}
	if err := lambda.PublishEvent(ctx, d, string(types.EventRunOverdue), id, schedule, date,
		fmt.Sprintf("run overdue for %s/%s/%s", id, schedule, date), detail); err != nil {
		d.Logger.Warn("failed to publish run overdue event", "error", err, "pipeline", id, "schedule", schedule, "date", date)
		return // no marker, so the next pass retries
	}
	if err := d.Store.WriteSensor(ctx, id, key, map[string]interface{}{"startedAt": tr.StartedAt}); err != nil {
		d.Logger.Warn("failed to write run overdue dedup marker", "error", err, "pipeline", id, "date", date)
	}
	d.Logger.Info("detected overdue run", "pipelineId", id, "schedule", schedule, "date", date, "overdueAt", detail["overdueAt"])
}
