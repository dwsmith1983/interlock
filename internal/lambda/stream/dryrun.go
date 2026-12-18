package stream

import (
	"context"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/aws/aws-lambda-go/events"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	pkgsla "github.com/dwsmith1983/interlock/pkg/sla"
	"github.com/dwsmith1983/interlock/pkg/types"
	"github.com/dwsmith1983/interlock/pkg/validation"
)

// handleDryRunTrigger processes a sensor event for a dry-run pipeline.
func handleDryRunTrigger(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, scheduleID, date string, now time.Time) error {
	marker, err := d.Store.GetDryRunMarker(ctx, pipelineID, scheduleID, date)
	if err != nil {
		return fmt.Errorf("get dry-run marker for %q: %w", pipelineID, err)
	}

	if marker != nil {
		triggeredAtStr, ok := marker.Data["triggeredAt"].(string)
		if !ok || triggeredAtStr == "" {
			d.Logger.WarnContext(ctx, "dry-run marker missing triggeredAt", "pipelineId", pipelineID)
			return nil
		}
		triggeredAt, parseErr := time.Parse(time.RFC3339, triggeredAtStr)
		if parseErr != nil {
			d.Logger.WarnContext(ctx, "dry-run marker has invalid triggeredAt",
				"pipelineId", pipelineID, "value", triggeredAtStr, "error", parseErr)
			return nil
		}
		lateBy := now.Sub(triggeredAt)

		if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunLateData), pipelineID, scheduleID, date,
			fmt.Sprintf("dry-run: late data arrived %.0fm after trigger point for %s", lateBy.Minutes(), pipelineID),
			map[string]interface{}{
				"triggeredAt": triggeredAtStr,
				"lateBy":      lateBy.String(),
			}); pubErr != nil {
			d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunLateData, "error", pubErr)
		}
		return nil
	}

	recordDryRunArrival(ctx, d, cfg, pipelineID, date, now)

	sensors, err := d.Store.GetAllSensors(ctx, pipelineID)
	if err != nil {
		return fmt.Errorf("get sensors for dry-run %q: %w", pipelineID, err)
	}
	lambda.DropOtherRunDateSensors(sensors, date)
	lambda.RemapPerPeriodSensors(sensors, date)

	result := validation.EvaluateRules(cfg.Validation.Trigger, cfg.Validation.Rules, sensors, now)
	if !result.Passed {
		d.Logger.Info("dry-run: trigger condition met but validation rules not satisfied",
			"pipelineId", pipelineID, "date", date)
		return nil
	}

	written, err := d.Store.WriteDryRunMarker(ctx, pipelineID, scheduleID, date, now)
	if err != nil {
		return fmt.Errorf("write dry-run marker for %q: %w", pipelineID, err)
	}
	if !written {
		return nil
	}

	if cfg.PostRun != nil && len(cfg.PostRun.Rules) > 0 {
		if baselineErr := lambda.CapturePostRunBaseline(ctx, d, pipelineID, scheduleID, date); baselineErr != nil {
			d.Logger.WarnContext(ctx, "dry-run: failed to capture post-run baseline",
				"pipelineId", pipelineID, "error", baselineErr)
		}
	}

	if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunWouldTrigger), pipelineID, scheduleID, date,
		fmt.Sprintf("dry-run: would trigger %s at %s", pipelineID, now.Format(time.RFC3339)),
		map[string]interface{}{
			"triggeredAt":    now.UTC().Format(time.RFC3339),
			"rulesEvaluated": len(cfg.Validation.Rules),
		}); pubErr != nil {
		d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunWouldTrigger, "error", pubErr)
	}

	var slaVerdict *dryRunSLAVerdict
	if cfg.SLA != nil && cfg.SLA.ExpectedDuration != "" {
		slaVerdict = publishDryRunSLAProjection(ctx, d, cfg, pipelineID, scheduleID, date, now)
	}

	completedDetail := map[string]interface{}{
		"triggeredAt": now.UTC().Format(time.RFC3339),
	}
	if slaVerdict != nil {
		completedDetail["slaStatus"] = slaVerdict.Status
		completedDetail["estimatedCompletion"] = slaVerdict.EstimatedCompletion
		if slaVerdict.Deadline != "" {
			completedDetail["deadline"] = slaVerdict.Deadline
		}
	} else {
		completedDetail["slaStatus"] = "n/a"
	}

	if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunCompleted), pipelineID, scheduleID, date,
		fmt.Sprintf("dry-run: observation complete for %s/%s", pipelineID, date),
		completedDetail); pubErr != nil {
		d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunCompleted, "error", pubErr)
	}

	d.Logger.Info("dry-run: would trigger",
		"pipelineId", pipelineID, "schedule", scheduleID, "date", date)
	return nil
}

// dryRunArrivalKey prefixes the row a dry run records a date's first sensor
// arrival in. It is apart from the live first-sensor-arrival row, so a
// pipeline switched to live neither alerts on a dry-run arrival nor starts
// its relative SLA from one.
const dryRunArrivalKey = "dry-run-first-sensor-arrival#"

// recordDryRunArrival records now as the date's first sensor arrival unless
// one is recorded, as the live path does when the trigger condition first
// matches: before the rules are evaluated, and not once the cutoff has
// passed, when the live path starts nothing. A failed write is logged.
func recordDryRunArrival(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, date string, now time.Time) {
	if lambda.CutoffPassed(cfg, date, now) {
		return
	}
	if _, err := d.Store.WriteSensorIfAbsent(ctx, pipelineID, dryRunArrivalKey+date, map[string]interface{}{
		"arrivedAt": now.UTC().Format(time.RFC3339),
	}); err != nil {
		d.Logger.WarnContext(ctx, "dry-run: failed to write first sensor arrival",
			"pipelineId", pipelineID, "date", date, "error", err)
	}
}

// dryRunSLAVerdict holds the SLA projection result.
type dryRunSLAVerdict struct {
	Status              string
	EstimatedCompletion string
	Deadline            string
}

// publishDryRunSLAProjection computes and publishes an SLA projection event:
// the trigger time plus expectedDuration against the earlier breach time of
// the date's SLAs. The status is "n/a" when no breach time applies or one
// that applies cannot be computed.
func publishDryRunSLAProjection(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, scheduleID, date string, triggeredAt time.Time) *dryRunSLAVerdict {
	expectedDur, err := time.ParseDuration(cfg.SLA.ExpectedDuration)
	if err != nil {
		d.Logger.WarnContext(ctx, "dry-run: invalid expectedDuration", "error", err)
		return nil
	}

	// Whole seconds, as the published times, so marginSeconds is their difference.
	estimatedCompletion := triggeredAt.Truncate(time.Second).Add(expectedDur)
	detail := map[string]interface{}{
		"triggeredAt":         triggeredAt.UTC().Format(time.RFC3339),
		"estimatedCompletion": estimatedCompletion.UTC().Format(time.RFC3339),
		"expectedDuration":    cfg.SLA.ExpectedDuration,
	}
	if cfg.SLA.MaxDuration != "" {
		detail["maxDuration"] = cfg.SLA.MaxDuration
	}

	verdict := &dryRunSLAVerdict{
		Status:              "n/a",
		EstimatedCompletion: estimatedCompletion.UTC().Format(time.RFC3339),
	}

	message := fmt.Sprintf("dry-run: SLA projection for %s: estimated completion %s, no SLA breach time for %s",
		pipelineID, estimatedCompletion.UTC().Format(time.RFC3339), date)

	if breachAt, arrivedAt, ok := dryRunBreachAt(ctx, d, cfg, pipelineID, scheduleID, date, triggeredAt); ok {
		if arrivedAt != "" {
			detail["sensorArrivalAt"] = arrivedAt
		}
		verdict.Deadline = breachAt.UTC().Format(time.RFC3339)
		detail["deadline"] = verdict.Deadline
		margin := breachAt.Sub(estimatedCompletion)
		detail["marginSeconds"] = margin.Seconds()
		verdict.Status = "met"
		message = fmt.Sprintf("dry-run: SLA projection for %s: SLA met with %.0fm margin",
			pipelineID, margin.Minutes())
		if estimatedCompletion.After(breachAt) {
			verdict.Status = "breach"
			message = fmt.Sprintf("dry-run: SLA projection for %s: would breach by %.0fm",
				pipelineID, math.Abs(margin.Minutes()))
		}
	}

	detail["status"] = verdict.Status

	if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunSLAProjection), pipelineID, scheduleID, date, message, detail); pubErr != nil {
		d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunSLAProjection, "error", pubErr)
	}

	return verdict
}

// dryRunBreachAt returns the earlier breach time of the date's SLAs: the
// sla.deadline breach when the deadline fits the date's form, and the
// relative breach, first sensor arrival plus sla.maxDuration, with that
// arrival ("" without maxDuration). It is false when neither applies or one
// that applies cannot be computed, which it logs.
func dryRunBreachAt(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, scheduleID, date string, triggeredAt time.Time) (breach time.Time, arrivedAt string, ok bool) {
	var breaches []time.Time
	if cfg.SLA.Deadline != "" && lambda.SLADeadlineFitsDate(cfg.SLA.Deadline, date) {
		slaOutput, err := lambda.HandleSLACalculate(lambda.SLAMonitorInput{
			PipelineID:       pipelineID,
			ScheduleID:       scheduleID,
			Date:             lambda.ResolveSLADate(cfg, date),
			Deadline:         cfg.SLA.Deadline,
			ExpectedDuration: cfg.SLA.ExpectedDuration,
			Timezone:         cfg.SLA.Timezone,
		}, triggeredAt)
		var breachAt time.Time
		if err == nil {
			breachAt, err = time.Parse(time.RFC3339, slaOutput.BreachAt)
		}
		if err != nil {
			d.Logger.WarnContext(ctx, "dry-run: SLA deadline resolution failed", "pipelineId", pipelineID, "date", date, "error", err)
			return time.Time{}, "", false
		}
		breaches = append(breaches, breachAt)
	}
	if cfg.SLA.MaxDuration != "" {
		var err error
		arrivedAt, err = dryRunSensorArrival(ctx, d, pipelineID, date, triggeredAt)
		var breachAt time.Time
		if err == nil {
			breachAt, _, err = pkgsla.CalculateRelativeDeadline(arrivedAt, cfg.SLA.MaxDuration, cfg.SLA.ExpectedDuration)
		}
		if err != nil {
			d.Logger.WarnContext(ctx, "dry-run: relative SLA resolution failed", "pipelineId", pipelineID, "date", date, "error", err)
			return time.Time{}, "", false
		}
		breaches = append(breaches, breachAt)
	}
	if len(breaches) == 0 {
		return time.Time{}, "", false
	}
	return slices.MinFunc(breaches, time.Time.Compare), arrivedAt, true
}

// dryRunSensorArrival is the start of the date's relative SLA: the arrival
// the dry run recorded. A missing row, or a missing, empty or non-string
// arrivedAt (as after a failed write, or past the cutoff), falls back to
// triggeredAt; an arrivedAt that is not RFC 3339 fails the relative SLA.
func dryRunSensorArrival(ctx context.Context, d *lambda.Deps, pipelineID, date string, triggeredAt time.Time) (string, error) {
	data, err := d.Store.GetSensorData(ctx, pipelineID, dryRunArrivalKey+date)
	if err != nil {
		return "", fmt.Errorf("read first sensor arrival: %w", err)
	}
	if at, ok := data["arrivedAt"].(string); ok && at != "" {
		return at, nil
	}
	return triggeredAt.UTC().Format(time.RFC3339), nil
}

// handleDryRunPostRunSensor handles post-run sensor events for date on
// dry-run pipelines.
func handleDryRunPostRunSensor(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, sensorKey, date string, sensorData map[string]interface{}) error {
	scheduleID := lambda.ResolveScheduleID(cfg)

	marker, err := d.Store.GetDryRunMarker(ctx, pipelineID, scheduleID, date)
	if err != nil {
		return fmt.Errorf("get dry-run marker for post-run %q: %w", pipelineID, err)
	}
	if marker == nil {
		return nil
	}

	baselineKey := "postrun-baseline#" + date
	baseline, err := d.Store.GetSensorData(ctx, pipelineID, baselineKey)
	if err != nil {
		return fmt.Errorf("get baseline for dry-run post-run: %w", err)
	}
	ruleKey, ruleBaseline := postRunBaselineEntry(cfg.PostRun.Rules, sensorKey, baseline)
	if ruleBaseline == nil {
		if !seedsPostRunBaseline(cfg.PostRun, ruleKey, sensorKey, date, sensorData) {
			return nil
		}
		if ruleBaseline, err = seedPostRunBaseline(ctx, d, pipelineID, date, ruleKey, baseline != nil, sensorData); err != nil || ruleBaseline == nil {
			return err
		}
	}

	driftField := lambda.ResolveDriftField(cfg.PostRun)
	threshold := 0.0
	if cfg.PostRun.DriftThreshold != nil {
		threshold = *cfg.PostRun.DriftThreshold
	}
	dr := lambda.DetectDrift(ruleBaseline, sensorData, driftField, threshold)
	if dr.Drifted {
		if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunDrift), pipelineID, scheduleID, date,
			fmt.Sprintf("dry-run: drift detected for %s: %.0f → %.0f — would re-run", pipelineID, dr.Previous, dr.Current),
			map[string]interface{}{
				"previousCount":  dr.Previous,
				"currentCount":   dr.Current,
				"delta":          dr.Delta,
				"driftThreshold": threshold,
				"driftField":     driftField,
				"sensorKey":      sensorKey,
			}); pubErr != nil {
			d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunDrift, "error", pubErr)
		}
	}

	return nil
}

// handleDryRunRerunRequest evaluates all rerun checks for dry-run pipelines.
func handleDryRunRerunRequest(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, schedule, date string, record events.DynamoDBEventRecord) error {
	if lambda.IsExcludedDate(cfg, date) {
		if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunRerunRejected), pipelineID, schedule, date,
			fmt.Sprintf("dry-run: rerun rejected for %s: execution date %s excluded by calendar", pipelineID, date),
			map[string]interface{}{
				"reason": "excluded by calendar",
			}); pubErr != nil {
			d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunRerunRejected, "error", pubErr)
		}
		return nil
	}

	reason := "manual"
	if img := record.Change.NewImage; img != nil {
		if r, ok := img["reason"]; ok && r.DataType() == events.DataTypeString {
			if v := r.String(); v != "" {
				reason = v
			}
		}
	}

	var budget int
	var sources []string
	switch reason {
	case "data-drift", "late-data":
		budget = driftRerunBudget(cfg)
		sources = driftRerunSources()
	default:
		budget = types.IntOrDefault(cfg.Job.MaxManualReruns, 1)
		sources = []string{reason}
	}

	count, err := d.Store.CountRerunsBySource(ctx, pipelineID, schedule, date, sources)
	if err != nil {
		return fmt.Errorf("dry-run: count reruns by source for %q: %w", pipelineID, err)
	}

	if count >= budget {
		if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunRerunRejected), pipelineID, schedule, date,
			fmt.Sprintf("dry-run: rerun rejected for %s: limit exceeded (%d/%d)", pipelineID, count, budget),
			map[string]interface{}{
				"reason":     "limit exceeded",
				"rerunCount": count,
				"budget":     budget,
			}); pubErr != nil {
			d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunRerunRejected, "error", pubErr)
		}
		return nil
	}

	tr, err := d.Store.GetTrigger(ctx, pipelineID, schedule, date)
	if err != nil {
		return fmt.Errorf("dry-run: read trigger for rerun request of %q: %w", pipelineID, err)
	}
	if tr != nil && tr.Status == types.TriggerStatusRunning {
		if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunRerunRejected), pipelineID, schedule, date,
			fmt.Sprintf("dry-run: rerun rejected for %s: %s", pipelineID, runInProgress(date)),
			map[string]interface{}{
				"reason": "run in progress",
			}); pubErr != nil {
			d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunRerunRejected, "error", pubErr)
		}
		return nil
	}

	cbStatus, err := runCircuitBreaker(ctx, d, pipelineID, schedule, date, reason)
	if err != nil {
		return fmt.Errorf("dry-run: %w", err)
	}
	if cbStatus == breakerRejected {
		if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunRerunRejected), pipelineID, schedule, date,
			fmt.Sprintf("dry-run: rerun rejected for %s: previous run succeeded and no sensor data has changed", pipelineID),
			map[string]interface{}{
				"reason":         "circuit breaker",
				"circuitBreaker": breakerRejected,
			}); pubErr != nil {
			d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunRerunRejected, "error", pubErr)
		}
		return nil
	}

	if pubErr := lambda.PublishEvent(ctx, d, string(types.EventDryRunWouldRerun), pipelineID, schedule, date,
		fmt.Sprintf("dry-run: would rerun %s (reason: %s)", pipelineID, reason),
		map[string]interface{}{
			"reason":         reason,
			"circuitBreaker": cbStatus,
			"rerunCount":     count,
			"budget":         budget,
		}); pubErr != nil {
		d.Logger.WarnContext(ctx, "failed to publish event", "type", types.EventDryRunWouldRerun, "error", pubErr)
	}

	d.Logger.Info("dry-run: would rerun",
		"pipelineId", pipelineID, "schedule", schedule, "date", date, "reason", reason)
	return nil
}

// handleDryRunJobFailure says what CompleteTrigger would decide for a
// dry-run pipeline's failure: an excluded date, a cancelled job and a job
// whose outcome is unknown are never retried, the failed row's own category
// picks the budget, and with no executions there are no retries so far.
func handleDryRunJobFailure(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, schedule, date string, category types.FailureCategory) error {
	maxRetries := cfg.Job.MaxRetries
	if category == types.FailurePermanent {
		maxRetries = types.IntOrDefault(cfg.Job.MaxCodeRetries, 1)
	}
	detail := map[string]interface{}{"retries": 0, "maxRetries": maxRetries}
	eventType, msg := types.EventDryRunWouldRetry, fmt.Sprintf("dry-run: would retry %s (0/%d)", pipelineID, maxRetries)
	switch {
	case lambda.IsExcludedDate(cfg, date):
		detail["reason"] = "excluded by calendar"
		eventType = types.EventDryRunRetryExhausted
		msg = fmt.Sprintf("dry-run: retry skipped for %s: execution date %s excluded by calendar", pipelineID, date)
	case category == types.FailureCancelled:
		detail["reason"] = "cancelled"
		eventType, msg = types.EventDryRunRetryExhausted, fmt.Sprintf("dry-run: retry skipped for %s: job cancelled", pipelineID)
	case category == types.FailureOutcomeUnknown:
		detail["reason"] = "outcome unknown"
		eventType, msg = types.EventDryRunRetryExhausted, fmt.Sprintf("dry-run: retry skipped for %s: job outcome unknown", pipelineID)
	case maxRetries <= 0: // retries so far (0) >= maxRetries, as CompleteTrigger checks
		eventType, msg = types.EventDryRunRetryExhausted, fmt.Sprintf("dry-run: retry limit reached (0/0) for %s", pipelineID)
	}
	if err := lambda.PublishEvent(ctx, d, string(eventType), pipelineID, schedule, date, msg, detail); err != nil {
		d.Logger.WarnContext(ctx, "failed to publish event", "type", eventType, "error", err)
	}
	d.Logger.Info("dry-run: job failure", "pipelineId", pipelineID, "schedule", schedule, "date", date,
		"event", eventType, "maxRetries", maxRetries)
	return nil
}
