package lambda

import (
	"context"
	"fmt"
	"time"

	"github.com/dwsmith1983/interlock/pkg/types"
)

const (
	// sensorInvalidReportTTL is how long a reported defect of one rule key
	// stays quiet: a writer that keeps sending it is reported once a day.
	sensorInvalidReportTTL = 24 * time.Hour
	// sensorInvalidClearTimeout bounds the marker delete after a failed publish.
	sensorInvalidClearTimeout = 5 * time.Second
)

// Roles of a sensor row in a SENSOR_INVALID event.
const (
	SensorRoleTrigger = "trigger"
	SensorRolePostRun = "post-run"
	SensorRoleRule    = "rule"
)

// ReportInvalidSensor publishes SENSOR_INVALID for a sensor row under ruleKey
// that names no valid run date, at most once a day per rule key and defect:
// it publishes only when its marker put wins. A failed publish deletes the
// marker and returns the error, so the stream delivers the record again.
func ReportInvalidSensor(ctx context.Context, d *Deps, pipelineID, ruleKey, sensorKey, role string, defect DateDefect) error {
	won, err := d.Store.MarkSensorInvalid(ctx, pipelineID, ruleKey, defect.Code, d.Now(), sensorInvalidReportTTL)
	if err != nil {
		return err
	}
	if !won {
		d.Logger.InfoContext(ctx, "sensor names no valid run date, already reported",
			"pipelineId", pipelineID, "ruleKey", ruleKey, "sensor", sensorKey, "code", defect.Code, "reason", defect.Reason)
		return nil
	}
	outcome := "nothing started"
	if role == SensorRoleRule {
		outcome = "its rule does not count it"
	}
	if err := PublishEvent(ctx, d, string(types.EventSensorInvalid), pipelineID, "", "",
		fmt.Sprintf("%s sensor %s of %s names no valid run date, %s: %s", role, sensorKey, pipelineID, outcome, defect.Reason),
		map[string]interface{}{"sensorKey": sensorKey, "role": role, "reason": defect.Reason}); err != nil {
		clearCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), sensorInvalidClearTimeout)
		defer cancel()
		if clrErr := d.Store.ClearSensorInvalid(clearCtx, pipelineID, ruleKey, defect.Code); clrErr != nil {
			d.Logger.ErrorContext(ctx, "failed to delete invalid sensor marker",
				"pipelineId", pipelineID, "ruleKey", ruleKey, "code", defect.Code, "error", clrErr)
		}
		return fmt.Errorf("publish %s for %q: %w", types.EventSensorInvalid, pipelineID, err)
	}
	return nil
}
