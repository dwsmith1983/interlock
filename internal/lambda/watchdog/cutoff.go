package watchdog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// checkTriggerDeadlines closes each RUN# key whose cutoff passed before its
// run started: a FAILED_FINAL trigger row and one SENSOR_DEADLINE_EXPIRED, so
// nothing more starts for that date. The cutoff is the row's (RunCutoffAt),
// so a run keeps the cutoff it was scheduled with. Rows are read strongly
// consistent, after run reconciliation. A pipeline whose RUN# rows cannot be
// read is skipped and its error returned.
func checkTriggerDeadlines(ctx context.Context, d *lambda.Deps) error {
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}

	now := d.Now()
	from := now.UTC().AddDate(0, 0, -runKeysDaysBack).Format("2006-01-02")
	to := now.UTC().AddDate(0, 0, runKeysDaysAhead).Format("2006-01-02")

	var errs []error
	for id, cfg := range configs {
		if cfg.DryRun {
			continue
		}

		runs, err := d.Store.ListRunsConsistent(ctx, id, from, to)
		if err != nil {
			d.Logger.Error("run key lookup failed in cutoff check", "pipelineId", id, "error", err)
			errs = append(errs, err)
			continue
		}
		if len(runs) == 0 {
			d.Logger.Debug("no RUN# rows in range, no cutoff check", "pipelineId", id)
			continue
		}

		scheduleID := lambda.ResolveScheduleID(cfg)
		var triggers map[string]*types.ControlRecord // read at the first key past its cutoff
		for i := range runs {
			key := runs[i].RunKey
			cutoffAt, fromRow := lambda.RunCutoffAt(cfg, &runs[i], key)
			if !cutoffPassed(cutoffAt, now) {
				continue
			}
			if !fromRow {
				d.Logger.Debug("RUN# row written by hand, cutoff from the config", "pipelineId", id, "runKey", key)
			}
			if triggers == nil {
				if triggers, err = listTriggers(ctx, d, id, scheduleID, from, to); err != nil {
					d.Logger.Error("trigger lookup failed in cutoff check", "pipelineId", id, "error", err)
					break
				}
			}
			if triggers[key] != nil {
				continue
			}
			// An error is retried on the next pass.
			if _, err := lambda.CloseRunAtCutoff(ctx, d, cfg, id, scheduleID, key, cutoffAt, "watchdog"); err != nil {
				d.Logger.Error("cutoff close failed", "pipelineId", id, "date", key, "error", err)
			}
		}
	}
	return errors.Join(errs...)
}

// cutoffPassed reports whether cutoffAt is set and now is at or after it.
func cutoffPassed(cutoffAt, now time.Time) bool {
	return !cutoffAt.IsZero() && !now.Before(cutoffAt)
}

// runsByKey reads the pipeline's RUN# rows from fromDate through toDate in
// one strongly consistent Query, keyed by run key. On a failed read, or a row
// that does not read, the store returns no runs, which leaves the map empty,
// and the error is returned with it.
func runsByKey(ctx context.Context, d *lambda.Deps, id, fromDate, toDate string) (map[string]*types.RunRecord, error) {
	runs, err := d.Store.ListRunsConsistent(ctx, id, fromDate, toDate)
	byKey := make(map[string]*types.RunRecord, len(runs))
	for i := range runs {
		byKey[runs[i].RunKey] = &runs[i]
	}
	return byKey, err
}

// listTriggers reads the pipeline's trigger rows for scheduleID from fromDate
// through toDate in one strongly consistent Query, keyed by run key. Each
// check reads its own, because reconciliation starts runs between checks.
func listTriggers(ctx context.Context, d *lambda.Deps, id, scheduleID, fromDate, toDate string) (map[string]*types.ControlRecord, error) {
	recs, err := d.Store.ListTriggersConsistent(ctx, id, scheduleID, fromDate, toDate)
	if err != nil {
		return nil, err
	}
	byKey := make(map[string]*types.ControlRecord, len(recs))
	for i := range recs {
		byKey[strings.TrimPrefix(recs[i].SK, types.TriggerSK(scheduleID, ""))] = &recs[i]
	}
	return byKey, nil
}
