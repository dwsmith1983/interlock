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

// scheduleIDs are the schedule ids a pipeline's TRIGGER# rows and SLA
// schedules can carry (lambda.ResolveScheduleID), for a pipeline whose
// schedule changed from cron to include or back.
var scheduleIDs = []string{"cron", "stream"}

// reconcileRuns makes each loaded pipeline's RUN# rows follow its schedule,
// dry runs included. It creates the missing row of an expected run whose
// start-by, else its cutoff, is still ahead. It rewrites a row whose times or
// scheduledFrom differ from its expected run, and deletes a row the schedule
// no longer holds while none of its times have passed. A run with a TRIGGER#
// row under either schedule id is never touched, nor is a row whose times
// have all passed. One pipeline's failure is logged and returned joined, and
// the others are still reconciled.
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

// reconcilePipelineRuns reconciles one pipeline's rows through
// runRowsDaysAhead days after now (UTC dates). It reads from runKeysDaysBack
// days before now, the oldest date whose cutoff can still be ahead. A row that
// cannot be changed does not stop the others.
func reconcilePipelineRuns(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, now time.Time) error {
	now = now.UTC()
	fromDate := now.AddDate(0, 0, -runKeysDaysBack).Format("2006-01-02")
	toDate := now.AddDate(0, 0, runRowsDaysAhead).Format("2006-01-02")
	// The walk is wider than the listed dates, or a listed row the schedule
	// still holds would be taken for dropped. At UTC+14 the first hour of
	// fromDate ends 13 hours before that UTC day starts, up to 37 hours before
	// now's time on it. West of UTC the last hours of toDate start on the UTC
	// day after it.
	expected, err := lambda.ExpectedRuns(cfg, now.AddDate(0, 0, -runKeysDaysBack-2), now.AddDate(0, 0, runRowsDaysAhead+2))
	if err != nil {
		return fmt.Errorf("expected runs: %w", err)
	}
	stored, err := d.Store.ListRuns(ctx, id, fromDate, toDate)
	if err != nil {
		return err
	}
	started, err := startedRuns(ctx, d, id, fromDate, toDate)
	if err != nil {
		return err
	}

	expectedByKey := make(map[string]types.RunRecord, len(expected))
	for _, r := range expected {
		expectedByKey[r.RunKey] = r
	}
	var errs []error
	storedKeys := make(map[string]bool, len(stored))
	for _, row := range stored {
		storedKeys[row.RunKey] = true
		if started[row.RunKey] || allPassed(row, now) {
			continue
		}
		want, isExpected := expectedByKey[row.RunKey]
		var err error
		switch {
		case isExpected && sameRun(row, want):
		case isExpected:
			err = changeRun(ctx, d, id, cfg, row.RunKey, "rewritten", now, func() error { return d.Store.WriteRun(ctx, id, want) })
		case !anyPassed(row, now):
			err = changeRun(ctx, d, id, cfg, row.RunKey, "deleted", now, func() error { return d.Store.DeleteRun(ctx, id, row.RunKey) })
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	for _, r := range expected {
		if started[r.RunKey] || storedKeys[r.RunKey] || !dueAfter(r, now) || r.RunKey[:len(toDate)] > toDate {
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

// changeRun applies the row's rewrite or delete (apply), named by change,
// unless the run has a TRIGGER# row by now. A run that starts after that read
// can still have its row changed. The run's SLA schedules under both schedule
// ids are deleted first, and the row stays as it was if one of those deletes
// fails. None are deleted for a dry run or a run dated past runKeysDaysAhead,
// because none are created for them. key is one that ListRuns returned, so the
// names deleted hold only a valid run key.
func changeRun(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, key, change string, now time.Time, apply func() error) error {
	for _, scheduleID := range scheduleIDs {
		tr, err := d.Store.GetTrigger(ctx, id, scheduleID, key)
		if err != nil || tr != nil {
			return err
		}
	}
	lastDate := now.AddDate(0, 0, runKeysDaysAhead).Format("2006-01-02")
	if !cfg.DryRun && key[:len(lastDate)] <= lastDate {
		var errs []error
		for _, scheduleID := range scheduleIDs {
			errs = append(errs, lambda.DeleteSLASchedules(ctx, d, id, scheduleID, key))
		}
		if err := errors.Join(errs...); err != nil {
			return fmt.Errorf("run %s left as it was: %w", key, err)
		}
	}
	if err := apply(); err != nil {
		return err
	}
	d.Logger.Info("run row changed", "pipelineId", id, "runKey", key, "change", change)
	return nil
}

// runTimes returns the run's set times.
func runTimes(r types.RunRecord) []time.Time {
	var times []time.Time
	for _, t := range []*time.Time{&r.StartBy, &r.CutoffAt, r.SLAWarningAt, r.SLABreachAt} {
		if t != nil && !t.IsZero() {
			times = append(times, *t)
		}
	}
	return times
}

// allPassed reports whether the run has times and all are at or before now.
func allPassed(r types.RunRecord, now time.Time) bool {
	times := runTimes(r)
	return len(times) > 0 && !slices.ContainsFunc(times, func(t time.Time) bool { return t.After(now) })
}

// anyPassed reports whether one of the run's times is at or before now.
func anyPassed(r types.RunRecord, now time.Time) bool {
	return slices.ContainsFunc(runTimes(r), func(t time.Time) bool { return !t.After(now) })
}

// sameRun reports whether two runs have the same scheduledFrom and times.
// Expected times are whole seconds, as RUN# rows store them.
func sameRun(a, b types.RunRecord) bool {
	same := func(x, y *time.Time) bool {
		if x == nil || y == nil {
			return x == y
		}
		return x.Equal(*y)
	}
	return a.ScheduledFrom == b.ScheduledFrom && a.StartBy.Equal(b.StartBy) && a.CutoffAt.Equal(b.CutoffAt) &&
		same(a.SLAWarningAt, b.SLAWarningAt) && same(a.SLABreachAt, b.SLABreachAt)
}

// dueAfter reports whether the run's start-by, else its cutoff, is after now.
func dueAfter(r types.RunRecord, now time.Time) bool {
	first := r.StartBy
	if first.IsZero() {
		first = r.CutoffAt
	}
	return first.After(now)
}
