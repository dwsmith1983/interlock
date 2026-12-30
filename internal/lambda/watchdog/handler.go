// Package watchdog implements the periodic health-check Lambda handler.
// It writes each pipeline's RUN# rows from its schedule, detects stale
// triggers, runs past their expected runtime with no SLA watching them, missed
// cron and inclusion schedules, missed sensor-triggered runs, missing post-run
// sensors and relative SLA breaches, schedules SLA
// alerts, closes runs past their trigger cutoff, reports rejected pipeline
// configs and deletes problem rows that have cleared.
package watchdog

import (
	"context"
	"errors"
	"fmt"
	"strings"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// HandleWatchdog runs periodic health checks. A RUN# row that does not read
// alerts once (badRunRowAlerts). Any other error in a check's tree fails it.
func HandleWatchdog(ctx context.Context, d *lambda.Deps) error {
	checks := []struct {
		name string
		fn   func(context.Context, *lambda.Deps) error
	}{
		{"run-reconciliation", reconcileRuns}, // first, so the checks below read the rows it wrote
		{"stale-triggers", detectStaleTriggers},
		{"overdue-runs", detectOverdueRuns},
		{"missed-schedules", detectMissedSchedules},
		{"missed-inclusion-schedules", detectMissedInclusionSchedules},
		{"sensor-trigger-reconciliation", reconcileSensorTriggers},
		{"sla-scheduling", scheduleSLAAlerts},
		{"trigger-deadlines", checkTriggerDeadlines},
		{"post-run-sensors", detectMissingPostRunSensors},
		{"relative-sla-breaches", detectRelativeSLABreaches},
		{"invalid-configs", reportInvalidConfigs},
		{"reminders", sendReminders},
	}

	var errs []error
	var failed []string
	alerts := badRunRowAlerts{seen: map[[2]string]bool{}}
	for _, c := range checks {
		err := c.fn(ctx, d)
		if err == nil {
			continue
		}
		d.Logger.Error(c.name+" failed", "error", err)
		bad, other := splitBadRunRows(err)
		if other = append(other, alerts.alert(ctx, d, bad)...); len(other) > 0 {
			errs = append(errs, fmt.Errorf("%s: %w", c.name, errors.Join(other...)))
			failed = append(failed, c.name)
		}
	}

	if alerts.left > 0 {
		d.Logger.Warn("bad RUN# row limit reached, rows left untried this pass", "limit", maxBadRunRowAlerts, "left", alerts.left)
	}
	if len(failed) > 0 {
		if pubErr := lambda.PublishEvent(ctx, d, string(types.EventWatchdogDegraded), "", "", "",
			fmt.Sprintf("watchdog checks failed: %s", strings.Join(failed, ", ")),
			map[string]interface{}{"kind": "check-failure", "checks": failed}); pubErr != nil {
			d.Logger.Error("failed to publish watchdog degraded event", "error", pubErr)
		}
		return errors.Join(errs...)
	}
	return nil
}
