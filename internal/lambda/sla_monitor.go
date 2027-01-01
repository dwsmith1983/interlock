package lambda

import (
	"time"

	pkgsla "github.com/dwsmith1983/interlock/pkg/sla"
)

// HandleSLACalculate is the exported entry point for SLA calculation.
// Used by the stream dry-run SLA projection and the sla package's cancel path.
func HandleSLACalculate(input SLAMonitorInput, now time.Time) (SLAMonitorOutput, error) {
	return handleSLACalculate(input, now)
}

// handleSLACalculate computes warning and breach times. Supports two modes:
//
//  1. Schedule-based (deadline): breachAt = deadline, warningAt = deadline - expectedDuration.
//  2. Relative (maxDuration + sensorArrivalAt): breachAt = sensorArrivalAt + maxDuration,
//     warningAt = breachAt - expectedDuration (or breachAt - 25% of maxDuration if no expectedDuration).
//
// Returns full ISO 8601 timestamps required by Step Functions TimestampPath.
func handleSLACalculate(input SLAMonitorInput, now time.Time) (SLAMonitorOutput, error) {
	if input.MaxDuration != "" && input.SensorArrivalAt != "" {
		return handleRelativeSLACalculate(input)
	}
	breach, warning, err := pkgsla.CalculateAbsoluteDeadline(
		input.Date, input.Deadline, input.ExpectedDuration, input.Timezone, now)
	if err != nil {
		return SLAMonitorOutput{}, err
	}
	return SLAMonitorOutput{
		WarningAt: warning.UTC().Format(time.RFC3339),
		BreachAt:  breach.UTC().Format(time.RFC3339),
	}, nil
}

// handleRelativeSLACalculate computes warning and breach times from
// sensorArrivalAt + maxDuration. Warning offset uses expectedDuration
// if provided, otherwise defaults to 25% of maxDuration (i.e. warning
// fires at 75% of the total allowed time).
func handleRelativeSLACalculate(input SLAMonitorInput) (SLAMonitorOutput, error) {
	breach, warning, err := pkgsla.CalculateRelativeDeadline(
		input.SensorArrivalAt, input.MaxDuration, input.ExpectedDuration)
	if err != nil {
		return SLAMonitorOutput{}, err
	}
	return SLAMonitorOutput{
		WarningAt: warning.UTC().Format(time.RFC3339),
		BreachAt:  breach.UTC().Format(time.RFC3339),
	}, nil
}
