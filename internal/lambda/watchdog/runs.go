package watchdog

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// runRowsDaysAhead is how many days past now (UTC dates) RUN# rows are
// created.
const runRowsDaysAhead = 7

// scheduleIDs are the schedule ids a pipeline's TRIGGER# rows can carry
// (lambda.ResolveScheduleID), for a pipeline whose schedule changed from cron
// to include or back.
var scheduleIDs = []string{"cron", "stream"}

// reconcileRuns creates the missing RUN# rows of each loaded pipeline's
// expected runs, dry runs included. Only a run whose start-by, else its
// cutoff, is still ahead gets a row, and none that has a TRIGGER# row under
// either schedule id. A stored row is left as it is, whatever its times. One
// pipeline's failure is logged and returned joined, and the others are still
// reconciled.
func reconcileRuns(ctx context.Context, d *lambda.Deps) error {
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}
	now := d.Now()
	var errs []error
	for _, id := range slices.Sorted(maps.Keys(configs)) {
		if err := reconcilePipelineRuns(ctx, d, id, configs[id], now); err != nil {
			d.Logger.Error("run reconciliation failed", "pipelineId", id, "error", err)
			errs = append(errs, fmt.Errorf("pipeline %s: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// reconcilePipelineRuns creates one pipeline's missing rows through
// runRowsDaysAhead days after now (UTC dates). It reads from runKeysDaysBack
// days before now, the oldest date whose cutoff can still be ahead.
func reconcilePipelineRuns(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, now time.Time) error {
	now = now.UTC()
	fromDate := now.AddDate(0, 0, -runKeysDaysBack).Format("2006-01-02")
	toDate := now.AddDate(0, 0, runRowsDaysAhead).Format("2006-01-02")
	// The last hours of toDate west of UTC start on the UTC day after it, so
	// the walk ends two days past it.
	expected, err := lambda.ExpectedRuns(cfg, now.AddDate(0, 0, -runKeysDaysBack), now.AddDate(0, 0, runRowsDaysAhead+2))
	if err != nil {
		return fmt.Errorf("expected runs: %w", err)
	}
	stored, err := d.Store.ListRuns(ctx, id, fromDate, toDate)
	if err != nil {
		return err
	}
	skip, err := startedRuns(ctx, d, id, fromDate, toDate)
	if err != nil {
		return err
	}
	for _, row := range stored {
		skip[row.RunKey] = true
	}

	var errs []error
	for _, r := range expected {
		if skip[r.RunKey] || !dueAfter(r, now) || r.RunKey[:len(toDate)] > toDate {
			continue
		}
		if err := d.Store.WriteRun(ctx, id, r); err != nil {
			errs = append(errs, err)
			continue
		}
		d.Logger.Info("run row changed", "pipelineId", id, "runKey", r.RunKey, "change", "created")
	}
	return errors.Join(errs...)
}

// startedRuns returns the run keys from fromDate through toDate that have a
// TRIGGER# row under either schedule id, read strongly consistent.
func startedRuns(ctx context.Context, d *lambda.Deps, id, fromDate, toDate string) (map[string]bool, error) {
	started := map[string]bool{}
	for _, scheduleID := range scheduleIDs {
		triggers, err := listTriggers(ctx, d, id, scheduleID, fromDate, toDate)
		if err != nil {
			return nil, err
		}
		for key := range triggers {
			started[key] = true
		}
	}
	return started, nil
}

// dueAfter reports whether the run's start-by, else its cutoff, is after now.
func dueAfter(r types.RunRecord, now time.Time) bool {
	first := r.StartBy
	if first.IsZero() {
		first = r.CutoffAt
	}
	return first.After(now)
}
