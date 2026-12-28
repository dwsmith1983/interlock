package watchdog

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// detectMissedSchedules is the start-by check for cron pipelines: for each RUN#
// row whose startBy passed before its job started, it publishes
// SCHEDULE_MISSED once (a SENSOR# marker per key keeps later passes quiet). A
// row without startBy is checked at the start-by the schedule gives its key,
// or logged and skipped when the schedule does not expect the key. Rows are
// read strongly consistent, after run reconciliation. A pipeline whose RUN#
// rows cannot be read is skipped and its error returned.
func detectMissedSchedules(ctx context.Context, d *lambda.Deps) error {
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}

	now := d.Now()
	from := now.UTC().AddDate(0, 0, -runKeysDaysBack).Format("2006-01-02")
	to := now.UTC().AddDate(0, 0, runKeysDaysAhead).Format("2006-01-02")

	var errs []error
	for id, cfg := range configs {
		if cfg.Schedule.Cron == "" || cfg.DryRun {
			continue
		}

		runs, err := d.Store.ListRunsConsistent(ctx, id, from, to)
		if err != nil {
			d.Logger.Error("run key lookup failed in start-by check", "pipelineId", id, "error", err)
			errs = append(errs, err)
			continue
		}
		if len(runs) == 0 {
			d.Logger.Debug("no RUN# rows in range, no start-by check", "pipelineId", id)
			continue
		}

		scheduleID := lambda.ResolveScheduleID(cfg)
		var triggers map[string]*types.ControlRecord // read at the first key past its start-by
		var expected map[string]time.Time            // made at the first row with no startBy
		for _, run := range runs {
			key := run.RunKey
			if lambda.IsExcludedDate(cfg, key) {
				continue
			}
			startBy := run.StartBy
			if startBy.IsZero() {
				if expected == nil {
					if expected, err = scheduleStartBys(cfg, now); err != nil {
						d.Logger.Error("expected runs failed in start-by check", "pipelineId", id, "error", err)
						errs = append(errs, fmt.Errorf("pipeline %s: %w", id, err))
						break
					}
				}
				if startBy = expected[key]; startBy.IsZero() {
					d.Logger.Warn("RUN# row has no startBy and the schedule expects no run for its key, no start-by check", "pipelineId", id, "runKey", key)
					continue
				}
			}
			if now.Before(startBy) {
				continue
			}
			if triggers == nil {
				if triggers, err = listTriggers(ctx, d, id, scheduleID, from, to); err != nil {
					d.Logger.Error("trigger lookup failed in start-by check", "pipelineId", id, "error", err)
					break
				}
			}
			checkStartBy(ctx, d, id, cfg, key, startBy, triggers[key])
		}
	}
	return errors.Join(errs...)
}

// scheduleStartBys returns the start-by the schedule gives each expected run
// key, with schedule.period applied, walking two days past the dates the
// start-by check reads on each side, as reconcilePipelineRuns does.
func scheduleStartBys(cfg *types.PipelineConfig, now time.Time) (map[string]time.Time, error) {
	now = now.UTC()
	runs, err := lambda.ExpectedRuns(cfg, now.AddDate(0, 0, -runKeysDaysBack-2), now.AddDate(0, 0, runKeysDaysAhead+2))
	if err != nil {
		return nil, fmt.Errorf("expected runs: %w", err)
	}
	startBys := make(map[string]time.Time, len(runs))
	for _, r := range runs {
		startBys[r.RunKey] = r.StartBy
	}
	return startBys, nil
}

// checkStartBy publishes SCHEDULE_MISSED for one run key past its start-by
// time, unless its job started (tr is its trigger row from the check's Query,
// nil when there is none), its run finished, or it was alerted already. The
// row is read again by key before the alert, as a run can start after the
// Query.
func checkStartBy(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, key string, startBy time.Time, tr *types.ControlRecord) {
	scheduleID := lambda.ResolveScheduleID(cfg)
	if startByMet(tr) {
		return
	}

	dedupKey := "schedule-missed-check#" + key
	if marker, err := d.Store.GetSensorData(ctx, id, dedupKey); err != nil || marker != nil {
		if err != nil {
			d.Logger.Error("dedup marker lookup failed in start-by check", "pipelineId", id, "date", key, "error", err)
		}
		return
	}
	tr, err := d.Store.GetTrigger(ctx, id, scheduleID, key)
	if err != nil {
		d.Logger.Error("trigger re-read failed in start-by check", "pipelineId", id, "date", key, "error", err)
		return
	}
	if startByMet(tr) {
		return
	}

	alertDetail := map[string]interface{}{"source": "watchdog", "cron": cfg.Schedule.Cron, "startBy": startBy.UTC().Format(time.RFC3339),
		"actionHint": "start-by time passed and the job has not started; the SLA is at risk"}
	if err := lambda.PublishEvent(ctx, d, string(types.EventScheduleMissed), id, scheduleID, key,
		fmt.Sprintf("job for %s on %s has not started by %s", id, key, alertDetail["startBy"]), alertDetail); err != nil {
		d.Logger.Warn("failed to publish missed schedule event", "error", err, "pipeline", id, "schedule", scheduleID, "date", key)
		return // no marker, so the next pass retries
	}
	if err := d.Store.WriteSensor(ctx, id, dedupKey, map[string]interface{}{"alerted": "true"}); err != nil {
		d.Logger.Warn("failed to write start-by dedup marker", "error", err, "pipeline", id, "date", key)
	}
	d.Logger.Info("detected missed start-by time", "pipelineId", id, "schedule", scheduleID, "date", key, "startBy", alertDetail["startBy"])
}

// startByMet reports whether a trigger row shows the job started or the run
// finished, so the start-by check sends nothing. FAILED_FINAL has sent its
// own final alert.
func startByMet(tr *types.ControlRecord) bool {
	return tr != nil && (tr.StartedAt != "" || tr.Status == types.TriggerStatusCompleted || tr.Status == types.TriggerStatusFailedFinal)
}

// detectMissedInclusionSchedules is the start-by check for include
// pipelines: each listed date from the lookback (PastInclusionDates) whose
// start-by passed with no trigger row gets IRREGULAR_SCHEDULE_MISSED once (a
// SENSOR# marker per date keeps later passes quiet). The start-by is the
// date's RUN# row's when the row has one, so a run keeps the start-by it was
// scheduled with. A date with no row (listed after its cutoff, or from
// before the first deploy) or a row with no startBy takes schedule.time on
// the date, or its local midnight without one (includeStartBy).
func detectMissedInclusionSchedules(ctx context.Context, d *lambda.Deps) error {
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}

	now := d.Now()

	for id, cfg := range configs {
		if cfg.Schedule.Include == nil || len(cfg.Schedule.Include.Dates) == 0 {
			continue
		}

		if cfg.DryRun {
			continue
		}

		tzLoc := lambda.ResolveTimezone(cfg.Schedule.Timezone)
		pastDates := lambda.PastInclusionDates(cfg.Schedule.Include.Dates, now, tzLoc)
		if len(pastDates) == 0 {
			continue
		}

		scheduleID := lambda.ResolveScheduleID(cfg)
		// A failed read leaves every date on the config's start-by. The other
		// checks alert a bad row.
		runs, err := runsByKey(ctx, d, id, pastDates[len(pastDates)-1], pastDates[0])
		if err != nil {
			d.Logger.Warn("RUN# read failed in inclusion start-by check, start-bys from the config", "pipelineId", id, "error", err)
		}

		for _, date := range pastDates {
			if lambda.IsExcludedDate(cfg, date) {
				continue
			}
			startBy, fromRow := includeStartBy(cfg, runs[date], date, tzLoc)
			if !fromRow {
				d.Logger.Debug("no RUN# startBy for the include date, start-by from the config", "pipelineId", id, "date", date)
			}
			if now.Before(startBy) {
				continue
			}

			found, err := d.Store.HasTriggerForDate(ctx, id, scheduleID, date)
			if err != nil {
				d.Logger.Error("failed to check trigger for inclusion schedule",
					"pipelineId", id, "date", date, "error", err)
				continue
			}
			if found {
				continue
			}

			dedupKey := "irregular-missed-check#" + date
			dedupData, err := d.Store.GetSensorData(ctx, id, dedupKey)
			if err != nil {
				d.Logger.Error("dedup marker lookup failed for inclusion schedule",
					"pipelineId", id, "date", date, "error", err)
				continue
			}
			if dedupData != nil {
				continue
			}

			alertDetail := map[string]interface{}{
				"source":     "watchdog",
				"actionHint": fmt.Sprintf("inclusion date %s expected to have a trigger — none found", date),
			}
			if err := lambda.PublishEvent(ctx, d, string(types.EventIrregularScheduleMissed), id, scheduleID, date,
				fmt.Sprintf("missed inclusion schedule for %s on %s", id, date), alertDetail); err != nil {
				d.Logger.Warn("failed to publish irregular schedule missed event", "error", err, "pipeline", id, "date", date)
				continue // no marker, so the next pass retries
			}

			if err := d.Store.WriteSensor(ctx, id, dedupKey, map[string]interface{}{
				"alerted": "true",
			}); err != nil {
				d.Logger.Warn("failed to write inclusion dedup marker", "error", err, "pipeline", id, "date", date)
			}

			d.Logger.Info("detected missed inclusion schedule",
				"pipelineId", id, "schedule", scheduleID, "date", date)
		}
	}
	return nil
}

// includeStartBy returns an include date's start-by: its RUN# row's startBy
// when run has one, with fromRow true, else schedule.time on the date in loc,
// or the date's local midnight without schedule.time. A schedule.time that
// does not parse gives the zero time, so the date is checked at once.
func includeStartBy(cfg *types.PipelineConfig, run *types.RunRecord, date string, loc *time.Location) (startBy time.Time, fromRow bool) {
	if run != nil && !run.StartBy.IsZero() {
		return run.StartBy, true
	}
	startBy, err := lambda.IncludeStartBy(date, cmp.Or(cfg.Schedule.Time, "00:00"), loc)
	if err != nil {
		return time.Time{}, false
	}
	return startBy, false
}
