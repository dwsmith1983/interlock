package watchdog

import (
	"context"
	"errors"
	"fmt"
	"slices"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// sendReminders deletes each open problem row whose problem has cleared
// (problemCleared) and sends no reminders yet. A pass with rows reloads the
// configs and the mapping, so one current load backs every decision. A
// rejected config keeps its pipeline's rows; a mapping that does not decode
// reads as nil, so every level reminds. A failed scan, config load or delete
// is returned.
func sendReminders(ctx context.Context, d *lambda.Deps) error {
	problems, err := d.Store.ScanProblems(ctx)
	if err != nil {
		return err
	}
	if len(problems) == 0 {
		return nil
	}
	d.ConfigCache.Invalidate()
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}
	rejected, err := d.ConfigCache.Rejected(ctx)
	if err != nil {
		return fmt.Errorf("load rejected configs: %w", err)
	}
	var m *types.Mapping
	if d.Mapping != nil {
		if m, err = d.Mapping.Get(ctx); err != nil {
			d.Logger.WarnContext(ctx, "mapping unavailable, every problem level reminds", "error", err)
		}
	}

	var errs []error
	for _, p := range problems {
		if slices.ContainsFunc(rejected, func(r store.RejectedConfig) bool { return r.PipelineID == p.PipelineID }) {
			continue // a rejected config is not a removed pipeline
		}
		if err := clearProblem(ctx, d, configs[p.PipelineID], m, p); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// clearProblem deletes p's row when its problem has cleared. A failed check is
// logged and keeps the row; a failed delete is returned.
func clearProblem(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, m *types.Mapping, p store.Problem) error {
	cleared, err := problemCleared(ctx, d, cfg, m, p)
	if err != nil {
		d.Logger.WarnContext(ctx, "problem check failed, keeping the row",
			"pipelineId", p.PipelineID, "date", p.Date, "type", p.Type, "error", err)
		return nil
	}
	if !cleared {
		return nil
	}
	deleted, err := d.Store.DeleteProblem(ctx, p)
	if err != nil {
		return err
	}
	if deleted {
		d.Logger.InfoContext(ctx, "problem cleared", "pipelineId", p.PipelineID, "date", p.Date, "type", p.Type)
	}
	return nil
}

// problemCleared reports whether p no longer needs reminders: always without
// a config, for a dry run, a type that does not repeat, a calendar-excluded
// date or a level whose reminder is none; otherwise by type, from the date's
// trigger row. A missed schedule clears once the run started (runStarted), an
// SLA breach once the run finished, a manual rerun once the row is not the
// COMPLETED one it was raised for, and the rest once a run COMPLETED. A failed
// trigger read is returned.
func problemCleared(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, m *types.Mapping, p store.Problem) (bool, error) {
	if cfg == nil || cfg.DryRun || !lambda.IsRepeatingType(p.Type) || lambda.IsExcludedDate(cfg, p.Date) ||
		!m.Reminds(m.Criticality(p.PipelineID)) {
		return true, nil
	}
	if p.Type == string(types.EventIrregularScheduleMissed) {
		return inclusionDateCleared(ctx, d, cfg, p)
	}
	tr, err := d.Store.GetTrigger(ctx, p.PipelineID, p.Schedule, p.Date)
	if err != nil {
		return false, err
	}
	switch types.EventDetailType(p.Type) {
	case types.EventScheduleMissed:
		return tr != nil && runStarted(*tr), nil
	case types.EventSLABreach, types.EventRelativeSLABreach:
		finished, _ := lambda.RunFinished(ctx, d, tr, p.PipelineID, p.Schedule, p.Date)
		return finished, nil
	case types.EventManualRerunRequired:
		return tr == nil || tr.Status != types.TriggerStatusCompleted || tr.CompletedAt != p.CompletedAt, nil
	default: // SENSOR_DEADLINE_EXPIRED, RETRY_EXHAUSTED, VALIDATION_EXHAUSTED, SFN_TIMEOUT, INFRA_FAILURE
		return tr != nil && tr.Status == types.TriggerStatusCompleted, nil
	}
}

// inclusionDateCleared: the date left the config's inclusion dates, or one
// of its trigger rows, daily or hourly, shows the run started.
func inclusionDateCleared(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, p store.Problem) (bool, error) {
	if cfg.Schedule.Include == nil || !slices.Contains(cfg.Schedule.Include.Dates, p.Date) {
		return true, nil
	}
	rows, err := d.Store.ListTriggers(ctx, p.PipelineID, p.Schedule, p.Date, p.Date)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(rows, runStarted), nil
}

// runStarted reports whether a trigger row shows its run started: the job
// started (startedAt set) or the row is no longer RUNNING.
func runStarted(tr types.ControlRecord) bool {
	return tr.StartedAt != "" || tr.Status != types.TriggerStatusRunning
}
