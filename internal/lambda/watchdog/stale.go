package watchdog

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
	"github.com/dwsmith1983/interlock/pkg/validation"
)

// detectStaleTriggers reads the RUNNING TRIGGER# rows from the live index and
// publishes an SFN_TIMEOUT event for any past their staleAt, then sets them
// FAILED_FINAL. A row whose publish fails stays RUNNING for the next pass.
// The index copy can lag the row, so each stale row is read again first: one
// that has since finished, gone or been given a fresh staleAt is left alone.
// The write applies only while the row is RUNNING with the staleAt that read
// saw, so a run that changes between the read and the write keeps its row,
// although its SFN_TIMEOUT is already published.
// A RUNNING row of a dry-run pipeline belongs to a run that started before the
// switch to dry run, or to a retry or rerun of one, and is closed too.
func detectStaleTriggers(ctx context.Context, d *lambda.Deps) error {
	triggers, err := d.Store.ListRunningTriggers(ctx)
	if err != nil {
		return err
	}

	now := d.Now()
	for _, tr := range triggers {
		if !isStaleTrigger(tr, now) {
			continue
		}

		pipelineID, schedule, date, err := parseTriggerRecord(tr)
		if err != nil {
			d.Logger.Warn("skipping unparseable trigger", "pk", tr.PK, "sk", tr.SK, "error", err)
			continue
		}

		cur, err := d.Store.GetTrigger(ctx, pipelineID, schedule, date)
		if err != nil {
			d.Logger.Error("failed to read stale trigger", "pipelineId", pipelineID, "schedule", schedule, "date", date, "error", err)
			continue
		}
		if cur == nil || cur.Status != types.TriggerStatusRunning || !isStaleTrigger(*cur, now) {
			continue
		}

		alertDetail := map[string]interface{}{
			"source":     "watchdog",
			"actionHint": "step function passed its stale deadline: check SFN execution history",
			"staleAt":    time.Unix(cur.StaleAt, 0).UTC().Format(time.RFC3339),
		}
		if err := lambda.PublishEvent(ctx, d, string(types.EventSFNTimeout), pipelineID, schedule, date,
			fmt.Sprintf("step function timed out for %s/%s/%s", pipelineID, schedule, date), alertDetail); err != nil {
			d.Logger.Warn("failed to publish SFN timeout event", "error", err, "pipeline", pipelineID, "schedule", schedule, "date", date)
			continue // still RUNNING with its staleAt, so the next pass retries
		}

		written, err := d.Store.FailStaleTrigger(ctx, pipelineID, schedule, date, cur.StaleAt)
		if err != nil {
			d.Logger.Error("failed to set trigger status to FAILED_FINAL",
				"pipelineId", pipelineID, "schedule", schedule, "date", date, "error", err)
			continue
		}
		if !written {
			d.Logger.Info("stale trigger changed before it was closed, left as it is",
				"pipelineId", pipelineID, "schedule", schedule, "date", date)
			continue
		}

		d.Logger.Info("detected stale trigger",
			"pipelineId", pipelineID, "schedule", schedule, "date", date)
	}
	return nil
}

// isStaleTrigger reports whether a RUNNING trigger row is past its staleAt.
// A row with no staleAt is never stale.
func isStaleTrigger(tr types.ControlRecord, now time.Time) bool {
	return tr.StaleAt > 0 && now.Unix() > tr.StaleAt
}

func parseTriggerRecord(tr types.ControlRecord) (pipelineID, schedule, date string, err error) {
	const pkPrefix = "PIPELINE#"
	if !strings.HasPrefix(tr.PK, pkPrefix) {
		return "", "", "", fmt.Errorf("unexpected PK format: %q", tr.PK)
	}
	pipelineID = tr.PK[len(pkPrefix):]

	const skPrefix = "TRIGGER#"
	trimmed := strings.TrimPrefix(tr.SK, skPrefix)
	if trimmed == tr.SK {
		return "", "", "", fmt.Errorf("unexpected SK format: %q", tr.SK)
	}
	parts := strings.SplitN(trimmed, "#", 2)
	if len(parts) != 2 {
		return "", "", "", fmt.Errorf("invalid TRIGGER SK format: %q", tr.SK)
	}
	return pipelineID, parts[0], parts[1], nil
}

// reconcileDaysAfterCutoff is how many days after a date's cutoff
// reconciliation still reads the date: the watchdog's own lookback for RUN#
// rows. A ready sensor row for an older date with no trigger row is left to
// the stream-router, which closes the date when the row is written again.
const reconcileDaysAfterCutoff = runKeysDaysBack

// reconcileSensorTriggers re-evaluates trigger conditions for sensor-triggered
// pipelines, with or without schedule.cron (cron is only the start-by time).
// Self-heals missed triggers caused by silent completion-write failures.
// A pipeline's trigger rows over its dates are read with one consistent Query
// before its first date is handled. A run that starts after that read keeps
// its row, since AcquireTriggerLock writes only where no row exists. Each
// date's cutoff is its RUN# row's (RunCutoffAt), from one consistent Query
// at the first date with no trigger row.
func reconcileSensorTriggers(ctx context.Context, d *lambda.Deps) error {
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}

	now := d.Now()

	for id, cfg := range configs {
		if cfg.DryRun {
			continue
		}

		dates, err := reconcileDates(ctx, d, id, cfg, now)
		if err != nil {
			d.Logger.Error("failed to get sensors for reconciliation",
				"pipelineId", id, "error", err)
			continue
		}
		if len(dates) == 0 {
			continue
		}

		scheduleID := lambda.ResolveScheduleID(cfg)
		triggers, err := listTriggers(ctx, d, id, scheduleID, dates[0], dates[len(dates)-1])
		if err != nil {
			d.Logger.Error("trigger lookup failed during reconciliation", "pipelineId", id, "error", err)
			continue
		}

		var runs map[string]*types.RunRecord // read at the first date with no trigger row
		readFailed := false
		for _, date := range dates {
			if hasTriggerFor(triggers, date) {
				continue
			}
			if runs == nil {
				// A failed read leaves self-heal on the config's cutoffs. The
				// other checks alert a bad row.
				if runs, err = runsByKey(ctx, d, id, dates[0], dates[len(dates)-1]); err != nil {
					readFailed = true
					d.Logger.Warn("RUN# read failed in sensor reconciliation, cutoffs from the config", "pipelineId", id, "error", err)
				}
			}
			cutoffAt, fromRow := lambda.RunCutoffAt(cfg, runs[date], date)
			if !fromRow && !readFailed {
				d.Logger.Debug("no RUN# row from the schedule, cutoff from the config", "pipelineId", id, "date", date)
			}

			// After the cutoff nothing starts: close the date instead.
			if cutoffPassed(cutoffAt, now) {
				if _, err := lambda.CloseRunAtCutoff(ctx, d, cfg, id, scheduleID, date, cutoffAt, "reconciliation"); err != nil {
					d.Logger.Error("cutoff close failed during reconciliation",
						"pipelineId", id, "date", date, "error", err)
				}
				continue
			}

			if lambda.IsJobTerminal(ctx, d, id, scheduleID, date) {
				continue
			}
			released := lambda.EvaluationReleased(ctx, d, id, scheduleID, date)

			acquired, err := d.Store.AcquireTriggerLock(ctx, id, scheduleID, date, lambda.ResolveTriggerLockTTL())
			if err != nil {
				d.Logger.Error("lock acquisition failed during reconciliation",
					"pipelineId", id, "date", date, "error", err)
				continue
			}
			if !acquired {
				continue
			}

			// A restart after a released evaluation keeps its first arrival.
			lambda.RecordFirstSensorArrival(ctx, d, id, date, now)
			if err := lambda.StartSFN(ctx, d, cfg, id, scheduleID, date); err != nil {
				if relErr := d.Store.ReleaseTriggerLock(ctx, id, scheduleID, date); relErr != nil {
					d.Logger.Warn("failed to release lock after SFN start failure during reconciliation", "error", relErr)
				}
				d.Logger.Error("SFN start failed during reconciliation",
					"pipelineId", id, "date", date, "error", err)
				continue
			}

			// A restart after a released evaluation is a normal start, not a
			// recovered trigger.
			eventType, msg, hint := types.EventTriggerRecovered, "trigger recovered for %s/%s/%s", "watchdog recovered missed sensor trigger"
			if released {
				eventType, msg, hint = types.EventJobTriggered, "evaluation restarted for %s/%s/%s", "evaluation restarted after its window closed"
			}
			alertDetail := map[string]interface{}{"source": "reconciliation", "actionHint": hint}
			if err := lambda.PublishEvent(ctx, d, string(eventType), id, scheduleID, date,
				fmt.Sprintf(msg, id, scheduleID, date), alertDetail); err != nil {
				d.Logger.Warn("failed to publish reconciliation event", "type", eventType, "error", err, "pipeline", id, "schedule", scheduleID, "date", date)
			}

			d.Logger.Info("recovered missed trigger",
				"pipelineId", id, "schedule", scheduleID, "date", date, "type", eventType)
		}
	}
	return nil
}

// reconcileDates returns, sorted and once each, the run dates of the
// pipeline's trigger key sensor rows that pass the trigger condition, name a
// valid run date, are not excluded, and whose cutoff is less than
// reconcileDaysAfterCutoff days ago. A row with no valid run date is logged
// and skipped; the stream-router reports it.
// Validation requires a cutoff, so every date has one. The window is the
// config's cutoff, not the RUN# row's: it bounds how far back the watchdog
// reads (its retention window) and is no time a run is expected by.
func reconcileDates(ctx context.Context, d *lambda.Deps, id string, cfg *types.PipelineConfig, now time.Time) ([]string, error) {
	trigger := cfg.Schedule.Trigger
	sensors, err := d.Store.GetSensorsWithPrefix(ctx, id, trigger.Key)
	if err != nil {
		return nil, err
	}

	rule := types.ValidationRule{Key: trigger.Key, Check: trigger.Check, Field: trigger.Field, Value: trigger.Value}
	var dates []string
	for sensorKey, sensorData := range sensors {
		if !lambda.SensorKeyMatches(sensorKey, trigger.Key) || !validation.EvaluateRule(rule, sensorData, now).Passed {
			continue
		}
		date, defect := lambda.ResolveExecutionDate(sensorData)
		if defect != nil {
			d.Logger.InfoContext(ctx, "sensor names no valid run date, not reconciled",
				"pipelineId", id, "sensor", sensorKey, "reason", defect.Reason)
			continue
		}
		if lambda.IsExcludedDate(cfg, date) {
			continue
		}
		if !now.Before(lambda.ResolveCutoffTime(cfg, date).AddDate(0, 0, reconcileDaysAfterCutoff)) {
			continue
		}
		dates = append(dates, date)
	}
	slices.Sort(dates)
	return slices.Compact(dates), nil
}

// hasTriggerFor reports whether a trigger row's run key begins with date, the
// rule HasTriggerForDate applies, so an hourly row counts for its day.
func hasTriggerFor(triggers map[string]*types.ControlRecord, date string) bool {
	for key := range triggers {
		if strings.HasPrefix(key, date) {
			return true
		}
	}
	return false
}
