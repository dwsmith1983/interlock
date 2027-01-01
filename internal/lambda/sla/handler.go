// Package sla implements the SLA monitor Lambda handler. It records a run's
// SLA verdict when the run ends.
package sla

import (
	"context"
	"fmt"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
)

// HandleSLAMonitor processes SLA monitor requests from Step Functions.
func HandleSLAMonitor(ctx context.Context, d *lambda.Deps, input lambda.SLAMonitorInput) (lambda.SLAMonitorOutput, error) {
	switch input.Mode {
	case "cancel":
		return handleSLACancel(ctx, d, input)
	default:
		return lambda.SLAMonitorOutput{}, fmt.Errorf("unknown SLA monitor mode: %q", input.Mode)
	}
}
