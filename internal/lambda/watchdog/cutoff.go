package watchdog

import (
	"context"
	"errors"
	"fmt"
	"strings"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// checkTriggerDeadlines closes each RUN# key whose schedule.trigger.cutoff
// passed before its run started: a FAILED_FINAL trigger row and one
// SENSOR_DEADLINE_EXPIRED, so nothing more starts for that date. Rows are read
// strongly consistent, after run reconciliation. A pipeline whose RUN# rows
// cannot be read is skipped and its error returned.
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
		for _, run := range runs {
			key := run.RunKey
			if !lambda.CutoffPassed(cfg, key, now) {
				continue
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
			if _, err := lambda.CloseRunAtCutoff(ctx, d, cfg, id, scheduleID, key, "watchdog"); err != nil {
				d.Logger.Error("cutoff close failed", "pipelineId", id, "date", key, "error", err)
			}
		}
	}
	return errors.Join(errs...)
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
