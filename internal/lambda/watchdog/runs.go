package watchdog

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// runRowsDaysAhead is how many days past now (UTC dates) RUN# rows are
// created.
const runRowsDaysAhead = 7

// reconcileTimePercent is the share, in percent, of the real time from the
// start of a pass to ctx's deadline that run reconciliation may take. No
// pipeline starts after it, and one still running is cut off at it. The
// checks after reconciliation keep the other half, 30 of the watchdog's 60
// seconds: they make a few calls per pipeline, while one hourly pipeline
// whose cutoff changed makes about 800 here. A pipeline left out is
// reconciled by a later pass.
const reconcileTimePercent = 50

// shufflePipelines puts a pass's pipeline ids in random order, so a pass the
// budget stops early leaves out different pipelines each time.
var shufflePipelines = func(ids []string) {
	rand.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
}

// reconcileRuns makes each loaded pipeline's RUN# rows follow its schedule,
// dry runs included, in random order within reconcileTimePercent of the time
// to ctx's deadline (no limit without one). It creates the missing row of an
// expected run whose start-by, else its cutoff, is still ahead. It rewrites a
// row whose times or scheduledFrom differ from its expected run, and deletes
// a row the schedule has dropped while none of its times have passed. A
// run with a TRIGGER# row under either schedule id is never touched, nor is a
// row whose times have all passed. One pipeline's failure is logged and
// returned joined, and the others are still reconciled. A stop for time is
// logged with the pipelines left and is no error, or Lambda would retry the
// whole pass. A stop because ctx itself is done returns ctx's error.
func reconcileRuns(ctx context.Context, d *lambda.Deps) error {
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}
	budget, cancel := reconcileBudget(ctx)
	defer cancel()
	ids := slices.Sorted(maps.Keys(configs))
	shufflePipelines(ids)
	now := d.Now()
	var errs []error
	for i, id := range ids {
		if budget.Err() == nil {
			err := reconcilePipelineRuns(budget, d, id, configs[id], now)
			if err == nil {
				continue
			}
			// A pipeline the budget cut off counts as left, not failed.
			if ctx.Err() != nil || budget.Err() == nil || !onlyDeadline(err) {
				d.Logger.Error("run reconciliation failed", "pipelineId", id, "error", err)
				errs = append(errs, fmt.Errorf("pipeline %s: %w", id, err))
				continue
			}
		}
		if err := ctx.Err(); err != nil {
			d.Logger.Error("run reconciliation stopped, its context is done", "pipelinesLeft", len(ids)-i, "error", err)
			errs = append(errs, fmt.Errorf("run reconciliation stopped with %d pipelines left: %w", len(ids)-i, err))
			break
		}
		d.Logger.Warn("run reconciliation stopped for its time budget", "pipelinesLeft", len(ids)-i)
		break
	}
	return errors.Join(errs...)
}

// reconcileBudget returns ctx cut off at reconcileTimePercent of the real time
// left to its deadline, or ctx itself without a deadline.
func reconcileBudget(ctx context.Context) (context.Context, context.CancelFunc) {
	deadline, ok := ctx.Deadline()
	if !ok {
		return ctx, func() {}
	}
	start := time.Now()
	return context.WithDeadline(ctx, start.Add(deadline.Sub(start)*reconcileTimePercent/100))
}

// onlyDeadline reports whether every error in err's tree ends in a passed
// context deadline.
func onlyDeadline(err error) bool {
	switch e := err.(type) { //nolint:errorlint // walks the tree one level at a time
	case interface{ Unwrap() []error }:
		return !slices.ContainsFunc(e.Unwrap(), func(err error) bool { return !onlyDeadline(err) })
	case interface{ Unwrap() error }:
		if inner := e.Unwrap(); inner != nil {
			return onlyDeadline(inner)
		}
	}
	return errors.Is(err, context.DeadlineExceeded)
}

// reconcilePipelineRuns reconciles one pipeline's rows through
// runRowsDaysAhead days after now (UTC dates). It reads from runKeysDaysBack
// days before now, the oldest date whose cutoff can still be ahead. A row that
// cannot be changed does not stop the others, while a done ctx stops the walk
// and its error is returned.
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
	// Strongly consistent, so the rows compared are as last written or
	// deleted, by hand or by an earlier pass.
	stored, err := d.Store.ListRunsConsistent(ctx, id, fromDate, toDate)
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
		if ctx.Err() != nil {
			break
		}
		storedKeys[row.RunKey] = true
		if started[row.RunKey] || allPassed(row, now) {
			continue
		}
		want, isExpected := expectedByKey[row.RunKey]
		var err error
		switch {
		case isExpected && sameRun(row, want):
		case isExpected:
			err = changeRun(ctx, d, id, row.RunKey, "rewritten", unscheduleIDs(cfg, row, &want), now, func() error { return d.Store.WriteRun(ctx, id, want) })
		case !anyPassed(row, now):
			err = changeRun(ctx, d, id, row.RunKey, "deleted", unscheduleIDs(cfg, row, nil), now, func() error { return d.Store.DeleteRun(ctx, id, row.RunKey) })
		}
		if err != nil {
			errs = append(errs, err)
		}
	}
	for _, r := range expected {
		if ctx.Err() != nil {
			break
		}
		if started[r.RunKey] || storedKeys[r.RunKey] || !dueAfter(r, now) || r.RunKey[:len(toDate)] > toDate {
			continue
		}
		if err := d.Store.WriteRun(ctx, id, r); err != nil {
			errs = append(errs, err)
			continue
		}
		d.Logger.Info("run row changed", "pipelineId", id, "runKey", r.RunKey, "change", "created")
	}
	return errors.Join(append(errs, ctx.Err())...)
}

// startedRuns returns the run keys from fromDate through toDate that have a
// TRIGGER# row under either schedule id, read strongly consistent.
func startedRuns(ctx context.Context, d *lambda.Deps, id, fromDate, toDate string) (map[string]bool, error) {
	started := map[string]bool{}
	for _, scheduleID := range lambda.ScheduleIDs {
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

// unscheduleIDs returns the schedule ids whose SLA schedules (warning and
// breach) are deleted before row is rewritten as want, or deleted when want
// is nil. A row written by hand (no scheduledFrom) says nothing of the
// schedules made from the config, and a run deleted with SLA times or
// rewritten with other ones can have schedules at the old times, so these get
// both ids. A run with no SLA times on either side has no schedules. The
// schedules are made from the config, though, so a row written before its
// config gained sla.deadline and not rewritten since (a pass the budget
// stopped, say) can have schedules that a delete leaves behind. One whose SLA
// times stay keeps its schedules under the id its config gives, and loses
// those under the other id, which a cron and include switch leaves behind to
// alert a second time. The deadline and timezone a schedule carries are only
// shown in its alert, and its breach time is the row's, so equal times are
// enough to keep it.
func unscheduleIDs(cfg *types.PipelineConfig, row types.RunRecord, want *types.RunRecord) []string {
	hasSLA := func(r types.RunRecord) bool { return r.SLAWarningAt != nil || r.SLABreachAt != nil }
	switch {
	case row.ScheduledFrom == "" || (want == nil && hasSLA(row)):
		return slices.Clone(lambda.ScheduleIDs)
	case want == nil || (!hasSLA(row) && !hasSLA(*want)):
		return nil
	case sameTime(row.SLAWarningAt, want.SLAWarningAt) && sameTime(row.SLABreachAt, want.SLABreachAt):
		current := lambda.ResolveScheduleID(cfg)
		return slices.DeleteFunc(slices.Clone(lambda.ScheduleIDs), func(s string) bool { return s == current })
	}
	return slices.Clone(lambda.ScheduleIDs)
}

// changeRun applies the row's rewrite or delete (apply), named by change,
// unless the run has a TRIGGER# row by now. A run that starts after that read
// can still have its row changed. The run's SLA schedules under scheduleIDs
// are deleted first, dry runs included, and the row stays as it was if one of
// those deletes fails. None are deleted for a run dated past
// runKeysDaysAhead, because none are created for it. key is one that ListRuns
// returned, so the names deleted hold only a valid run key.
func changeRun(ctx context.Context, d *lambda.Deps, id, key, change string, scheduleIDs []string, now time.Time, apply func() error) error {
	for _, scheduleID := range lambda.ScheduleIDs {
		tr, err := d.Store.GetTrigger(ctx, id, scheduleID, key)
		if err != nil || tr != nil {
			return err
		}
	}
	lastDate := now.AddDate(0, 0, runKeysDaysAhead).Format("2006-01-02")
	if key[:len(lastDate)] <= lastDate {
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
	return a.ScheduledFrom == b.ScheduledFrom && a.StartBy.Equal(b.StartBy) && a.CutoffAt.Equal(b.CutoffAt) &&
		sameTime(a.SLAWarningAt, b.SLAWarningAt) && sameTime(a.SLABreachAt, b.SLABreachAt)
}

// sameTime reports whether two optional times are both unset or equal.
func sameTime(x, y *time.Time) bool {
	if x == nil || y == nil {
		return x == y
	}
	return x.Equal(*y)
}

// dueAfter reports whether the run's start-by, else its cutoff, is after now.
func dueAfter(r types.RunRecord, now time.Time) bool {
	first := r.StartBy
	if first.IsZero() {
		first = r.CutoffAt
	}
	return first.After(now)
}
