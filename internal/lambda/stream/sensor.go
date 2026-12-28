package stream

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/aws/aws-lambda-go/events"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
	"github.com/dwsmith1983/interlock/pkg/validation"
)

// handleSensorEvent evaluates the trigger condition for a sensor write
// and starts the Step Function execution if all conditions are met.
func handleSensorEvent(ctx context.Context, d *lambda.Deps, pk, sk string, record events.DynamoDBEventRecord) error {
	pipelineID := strings.TrimPrefix(pk, "PIPELINE#")
	if pipelineID == pk {
		return fmt.Errorf("unexpected PK format: %q", pk)
	}

	cfg, err := lambda.GetValidatedConfig(ctx, d, pipelineID)
	if err != nil {
		return fmt.Errorf("load config for %q: %w", pipelineID, err)
	}
	if cfg == nil {
		d.Logger.Warn("no config found for pipeline", "pipelineId", pipelineID)
		return nil
	}

	trigger := cfg.Schedule.Trigger

	// Check if this sensor key matches the trigger condition: the key itself
	// or a per-period key like "hourly-status#2026-03-03T18".
	sensorKey := strings.TrimPrefix(sk, "SENSOR#")
	sensorData := lambda.ExtractSensorData(record.Change.NewImage)
	if !lambda.SensorKeyMatches(sensorKey, trigger.Key) {
		// Trigger key doesn't match — check if this sensor matches a post-run rule.
		if cfg.PostRun != nil && lambda.MatchesPostRunRule(sensorKey, cfg.PostRun.Rules) {
			return handlePostRunSensorEvent(ctx, d, cfg, pipelineID, sensorKey, sensorData, record.Change.ApproximateCreationDateTime.Time)
		}
		return reportDatelessRuleSensor(ctx, d, cfg, pipelineID, sensorKey, sensorData)
	}

	// Capture current time once for consistent use across rule evaluation,
	// the cutoff and the late-data check.
	now := d.Now()

	// Build a validation rule from the trigger condition and evaluate it.
	rule := types.ValidationRule{
		Key:   trigger.Key,
		Check: trigger.Check,
		Field: trigger.Field,
		Value: trigger.Value,
	}
	result := validation.EvaluateRule(rule, sensorData, now)
	if !result.Passed {
		d.Logger.Info("trigger condition not met",
			"pipelineId", pipelineID,
			"sensor", sensorKey,
			"reason", result.Reason,
		)
		return reportDatelessRuleSensor(ctx, d, cfg, pipelineID, sensorKey, sensorData)
	}

	// The run date comes from the row alone. A passing row without a valid
	// one starts nothing, in dry run too, and is reported.
	date, defect := lambda.ResolveExecutionDate(sensorData)
	if defect != nil {
		return lambda.ReportInvalidSensor(ctx, d, pipelineID, trigger.Key, sensorKey, lambda.SensorRoleTrigger, *defect)
	}
	scheduleID := lambda.ResolveScheduleID(cfg)

	// Calendar exclusions apply to the run date, in dry run too. An excluded
	// date never reaches the late-data check.
	if lambda.IsExcludedDate(cfg, date) {
		d.Logger.Info("pipeline excluded by calendar", "pipelineId", pipelineID, "date", date)
		if pubErr := lambda.PublishEvent(ctx, d, string(types.EventPipelineExcluded), pipelineID, scheduleID, date,
			fmt.Sprintf("sensor trigger suppressed for %s: run date %s excluded by calendar", pipelineID, date)); pubErr != nil {
			d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventPipelineExcluded, "error", pubErr)
		}
		return nil
	}

	// What a manual-rerun event says about this write when it is late data.
	late := manualRerunInput{sensorKey: sensorKey, sensorData: sensorData, arrivedAt: record.Change.ApproximateCreationDateTime.Time}
	if late.arrivedAt.Unix() <= 0 {
		late.arrivedAt = now
	}

	// A dry run records what would happen and never starts SFN. A date that
	// started before the switch to dry run is a real run: a write for it is
	// only late data, and no lock is taken, as its row may be under the other
	// schedule ID.
	dryRun, err := lambda.IsDryRun(ctx, d, cfg, pipelineID, date)
	if err != nil {
		return err
	}
	if dryRun {
		return handleDryRunTrigger(ctx, d, cfg, pipelineID, scheduleID, date, now)
	}
	if cfg.DryRun {
		return handleLateData(ctx, d, cfg, pipelineID, scheduleID, date, now, late)
	}

	// After the cutoff nothing starts for the date. Close it when it has no
	// trigger row yet; otherwise only late data is handled. An error fails
	// the record, so its redelivery retries the close.
	if lambda.CutoffPassed(cfg, date, now) {
		closed, err := lambda.CloseRunAtCutoff(ctx, d, cfg, pipelineID, scheduleID, date, lambda.ResolveCutoffTime(cfg, date), "stream-router")
		if err != nil {
			return fmt.Errorf("close %q at its cutoff: %w", pipelineID, err)
		}
		if !closed {
			if err := handleLateData(ctx, d, cfg, pipelineID, scheduleID, date, now, late); err != nil {
				return err
			}
			d.Logger.InfoContext(ctx, "sensor ignored: run date will not start",
				"pipelineId", pipelineID, "schedule", scheduleID, "date", date)
		}
		return nil
	}

	// Acquire trigger lock to prevent duplicate executions.
	acquired, err := d.Store.AcquireTriggerLock(ctx, pipelineID, scheduleID, date, lambda.ResolveTriggerLockTTL())
	if err != nil {
		return fmt.Errorf("acquire trigger lock for %q: %w", pipelineID, err)
	}
	if !acquired {
		if err := handleLateData(ctx, d, cfg, pipelineID, scheduleID, date, now, late); err != nil {
			return err
		}
		d.Logger.InfoContext(ctx, "trigger lock already held",
			"pipelineId", pipelineID,
			"schedule", scheduleID,
			"date", date,
		)
		return nil
	}

	lambda.RecordFirstSensorArrival(ctx, d, pipelineID, date, now)

	// Start Step Function execution.
	if err := lambda.StartSFN(ctx, d, cfg, pipelineID, scheduleID, date); err != nil {
		if relErr := d.Store.ReleaseTriggerLock(ctx, pipelineID, scheduleID, date); relErr != nil {
			d.Logger.Warn("failed to release lock after SFN start failure", "error", relErr)
		}
		return fmt.Errorf("start SFN for %q: %w", pipelineID, err)
	}

	// Logged only: a retried record would start the run again.
	if err := lambda.PublishEvent(ctx, d, string(types.EventJobTriggered), pipelineID, scheduleID, date,
		fmt.Sprintf("stream trigger fired for %s", pipelineID)); err != nil {
		d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventJobTriggered, "error", err)
	}

	d.Logger.Info("started step function execution",
		"pipelineId", pipelineID,
		"schedule", scheduleID,
		"date", date,
	)
	return nil
}

// reportDatelessRuleSensor reports a write to a validation rule's sensor key
// whose row names no valid run date: such a row never counts for a run. A
// passing trigger sensor that is also a rule sensor is reported as the
// trigger, and the shared marker keeps it to one report.
func reportDatelessRuleSensor(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, sensorKey string, sensorData map[string]interface{}) error {
	_, defect := lambda.ResolveExecutionDate(sensorData)
	if defect == nil {
		return nil
	}
	for _, rule := range cfg.Validation.Rules {
		if lambda.SensorKeyMatches(sensorKey, rule.Key) {
			return lambda.ReportInvalidSensor(ctx, d, pipelineID, rule.Key, sensorKey, lambda.SensorRoleRule, *defect)
		}
	}
	return nil
}

// handleLateData requests a rerun when the sensor is late data for a date
// whose run completed. It runs only when this record started nothing, so a
// failed check is returned and the record retried.
func handleLateData(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, scheduleID, date string, now time.Time, late manualRerunInput) error {
	if err := checkLateDataArrival(ctx, d, cfg, pipelineID, scheduleID, date, now, late); err != nil {
		return fmt.Errorf("check late data for %q/%s: %w", pipelineID, date, err)
	}
	return nil
}
