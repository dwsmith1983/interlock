package trigger

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// SFNAPI is the subset of the AWS Step Functions client used by the trigger package.
type SFNAPI interface {
	StartExecution(ctx context.Context, params *sfn.StartExecutionInput, optFns ...func(*sfn.Options)) (*sfn.StartExecutionOutput, error)
	DescribeExecution(ctx context.Context, params *sfn.DescribeExecutionInput, optFns ...func(*sfn.Options)) (*sfn.DescribeExecutionOutput, error)
}

// ExecuteSFN starts an AWS Step Functions execution named by the run ID. On a
// Standard state machine a second start of the same run gets the execution
// the first one started: the same ARN while it runs with the same input, and
// ExecutionAlreadyExists once it has closed or when its input differs, which
// counts as launched.
func ExecuteSFN(ctx context.Context, cfg *types.StepFunctionTriggerConfig, client SFNAPI) (map[string]interface{}, error) {
	if cfg.StateMachineARN == "" {
		return nil, fmt.Errorf("step-function trigger: stateMachineArn is required")
	}
	if cfg.Run.RunID == "" {
		return nil, fmt.Errorf("step-function trigger: run ID is required for the execution name")
	}

	input := &sfn.StartExecutionInput{
		StateMachineArn: &cfg.StateMachineARN,
		Name:            &cfg.Run.RunID,
	}

	if len(cfg.Arguments) > 0 {
		b, err := json.Marshal(cfg.Arguments)
		if err != nil {
			return nil, fmt.Errorf("step-function trigger: marshaling arguments: %w", err)
		}
		s := string(b)
		input.Input = &s
	}

	arn := ""
	out, err := client.StartExecution(ctx, input)
	var exists *sfntypes.ExecutionAlreadyExists
	switch {
	case errors.As(err, &exists):
		var ok bool
		if arn, ok = executionARN(cfg.StateMachineARN, cfg.Run.RunID); !ok {
			return nil, fmt.Errorf("step-function trigger: execution %q exists but %q is not a state machine ARN: %w",
				cfg.Run.RunID, cfg.StateMachineARN, err)
		}
	case err != nil:
		return nil, fmt.Errorf("step-function trigger: StartExecution failed: %w", err)
	case out.ExecutionArn != nil:
		arn = *out.ExecutionArn
	}

	meta := map[string]interface{}{
		"sfn_execution_arn": arn,
	}
	return meta, nil
}

// executionARN is the ARN of the execution called name of the state machine
// smARN. An execution started through a version or alias ARN
// (stateMachine:<name>:<qualifier>) has the unqualified execution ARN.
func executionARN(smARN, name string) (string, bool) {
	parts := strings.Split(smARN, ":")
	if (len(parts) != 7 && len(parts) != 8) || parts[0] != "arn" || parts[5] != "stateMachine" {
		return "", false
	}
	return strings.Join([]string{"arn", parts[1], parts[2], parts[3], parts[4], "execution", parts[6], name}, ":"), true
}

// checkSFNStatus checks the status of a Step Functions execution.
func (r *Runner) checkSFNStatus(ctx context.Context, metadata map[string]interface{}) (StatusResult, error) {
	execArn, _ := metadata["sfn_execution_arn"].(string)
	if execArn == "" {
		return StatusResult{State: RunCheckRunning, Message: "missing sfn metadata"}, nil
	}

	client, err := r.getSFNClient(ctx, "")
	if err != nil {
		return StatusResult{}, fmt.Errorf("sfn status: getting client: %w", err)
	}

	out, err := client.DescribeExecution(ctx, &sfn.DescribeExecutionInput{
		ExecutionArn: &execArn,
	})
	if err != nil {
		return StatusResult{}, fmt.Errorf("sfn status: DescribeExecution failed: %w", err)
	}

	state := out.Status
	switch state {
	case sfntypes.ExecutionStatusSucceeded:
		return StatusResult{State: RunCheckSucceeded, Message: string(state)}, nil
	case sfntypes.ExecutionStatusTimedOut:
		return StatusResult{State: RunCheckFailed, Message: string(state), FailureCategory: types.FailureTimeout}, nil
	case sfntypes.ExecutionStatusAborted:
		return StatusResult{State: RunCheckFailed, Message: string(state), FailureCategory: types.FailureCancelled}, nil
	case sfntypes.ExecutionStatusFailed:
		return StatusResult{State: RunCheckFailed, Message: string(state), FailureCategory: types.FailureTransient}, nil
	default:
		return StatusResult{State: RunCheckRunning, Message: string(state)}, nil
	}
}
