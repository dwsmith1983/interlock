package sla

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// handleSLAFireAlert publishes an SLA alert event to EventBridge, unless the
// run date is calendar-excluded, has an SLA verdict or its run has finished,
// or the run has not started and gets no alert (notStartedReason).
func handleSLAFireAlert(ctx context.Context, d *lambda.Deps, input lambda.SLAMonitorInput) (lambda.SLAMonitorOutput, error) {
	output := func() lambda.SLAMonitorOutput {
		return lambda.SLAMonitorOutput{AlertType: input.AlertType, FiredAt: d.Now().UTC().Format(time.RFC3339)}
	}
	suppress := func(reason string) lambda.SLAMonitorOutput {
		d.Logger.InfoContext(ctx, "suppressing SLA alert", "reason", reason, "pipeline", input.PipelineID,
			"schedule", input.ScheduleID, "date", input.Date, "alertType", input.AlertType)
		return output()
	}
	var tr *types.ControlRecord
	if d.Store != nil {
		// A schedule made before its date joined a calendar stays quiet. A
		// failed config or mapping read, or a calendar that does not resolve,
		// alerts anyway: a lost alert costs more than a stray one.
		cfg, err := d.Store.GetResolvedConfig(ctx, input.PipelineID)
		if err != nil {
			d.Logger.WarnContext(ctx, "config lookup failed in fire-alert, proceeding with alert",
				"pipeline", input.PipelineID, "error", err)
		} else if cfg != nil && lambda.IsExcludedDate(cfg, input.Date) {
			return suppress("run date excluded by calendar"), nil
		}
		tr, err = d.Store.GetTrigger(ctx, input.PipelineID, input.ScheduleID, input.Date)
		if err != nil {
			d.Logger.WarnContext(ctx, "trigger lookup failed in fire-alert, proceeding with alert",
				"pipeline", input.PipelineID, "error", err)
		} else if over, reason := lambda.SLAAlertsOver(ctx, d, tr, input.PipelineID, input.ScheduleID, input.Date); over {
			return suppress(reason), nil
		} else if tr == nil {
			if reason := notStartedReason(ctx, d, input, cfg != nil && cfg.DryRun); reason != "" {
				return suppress(reason), nil
			}
		}
	}

	if input.AlertType == "SLA_WARNING" && input.BreachAt != "" {
		breachAt, err := time.Parse(time.RFC3339, input.BreachAt)
		if err == nil && !d.Now().UTC().Before(breachAt) {
			d.Logger.InfoContext(ctx, "suppressing SLA_WARNING (past breach time)",
				"pipeline", input.PipelineID, "breachAt", input.BreachAt)
			return output(), nil
		}
	}

	status := "not started"
	if tr != nil {
		status = tr.Status
	}
	source := "schedule"
	actionHint := "pipeline not started — check sensor data"
	switch {
	case status == types.TriggerStatusRunning:
		actionHint = "pipeline running — may complete before breach"
	case status == "not started" && input.AlertType == "SLA_BREACH":
		actionHint = "pipeline not started — investigate trigger"
	}

	alertDetail := map[string]interface{}{
		"status":     status,
		"source":     source,
		"actionHint": actionHint,
	}
	if input.BreachAt != "" {
		alertDetail["breachAt"] = input.BreachAt
	}
	addDeadline(alertDetail, input)

	msg := fmt.Sprintf("pipeline %s: %s", input.PipelineID, input.AlertType)

	if err := lambda.PublishEvent(ctx, d, input.AlertType, input.PipelineID, input.ScheduleID, input.Date, msg, alertDetail); err != nil {
		return lambda.SLAMonitorOutput{}, fmt.Errorf("publish SLA event: %w", err)
	}

	return output(), nil
}

// notStartedReason returns why a run that has not started, with no TRIGGER#
// row under either schedule id, gets no alert: it is a dry run, or it has no
// RUN# row. It returns "" for a run that started, which is a real run even if
// its pipeline is in dry run now. A failed read, or a RUN# row that does not
// read, logs a warning and returns "", so the alert goes out.
func notStartedReason(ctx context.Context, d *lambda.Deps, input lambda.SLAMonitorInput, dryRun bool) string {
	failed := func(err error) string {
		d.Logger.WarnContext(ctx, "run lookup failed in fire-alert, proceeding with alert",
			"pipeline", input.PipelineID, "schedule", input.ScheduleID, "date", input.Date, "error", err)
		return ""
	}
	for _, scheduleID := range lambda.ScheduleIDs {
		if tr, err := d.Store.GetTrigger(ctx, input.PipelineID, scheduleID, input.Date); err != nil {
			return failed(err)
		} else if tr != nil {
			return ""
		}
	}
	if dryRun {
		return "dry run has not started"
	}
	run, err := d.Store.GetRun(ctx, input.PipelineID, input.Date)
	var bad *store.BadRunRowError
	switch {
	case errors.As(err, &bad):
		d.Logger.WarnContext(ctx, "run row does not read in fire-alert, proceeding with alert",
			"pipeline", input.PipelineID, "schedule", input.ScheduleID, "date", input.Date, "error", err)
		return ""
	case err != nil:
		return failed(err)
	case run == nil:
		return "run is no longer expected"
	}
	return ""
}

// addDeadline adds the configured deadline, if any, and the time zone it is
// read in to an event detail.
func addDeadline(detail map[string]interface{}, input lambda.SLAMonitorInput) {
	if input.Deadline == "" {
		return
	}
	detail["deadline"] = input.Deadline
	detail["timezone"] = cmp.Or(input.Timezone, "UTC")
}
