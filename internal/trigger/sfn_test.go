package trigger

import (
	"context"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"
	"github.com/dwsmith1983/interlock/pkg/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type mockSFNClient struct {
	startIn     *sfn.StartExecutionInput
	startOut    *sfn.StartExecutionOutput
	startErr    error
	describeOut *sfn.DescribeExecutionOutput
	describeErr error
}

func (m *mockSFNClient) StartExecution(ctx context.Context, params *sfn.StartExecutionInput, optFns ...func(*sfn.Options)) (*sfn.StartExecutionOutput, error) {
	m.startIn = params
	return m.startOut, m.startErr
}

func (m *mockSFNClient) DescribeExecution(ctx context.Context, params *sfn.DescribeExecutionInput, optFns ...func(*sfn.Options)) (*sfn.DescribeExecutionOutput, error) {
	return m.describeOut, m.describeErr
}

func TestExecuteSFN_Success(t *testing.T) {
	arn := "arn:aws:states:us-east-1:123456789:execution:my-sm:exec-1"
	client := &mockSFNClient{
		startOut: &sfn.StartExecutionOutput{ExecutionArn: &arn},
	}

	cfg := &types.StepFunctionTriggerConfig{
		StateMachineARN: "arn:aws:states:us-east-1:123456789:stateMachine:my-sm",
		Run:             types.RunIdentity{RunID: "exec-1"},
	}

	meta, err := ExecuteSFN(context.Background(), cfg, client)
	require.NoError(t, err)
	assert.Equal(t, arn, meta["sfn_execution_arn"])
}

func TestExecuteSFN_WithArguments(t *testing.T) {
	arn := "arn:aws:states:us-east-1:123:execution:sm:exec-2"
	client := &mockSFNClient{
		startOut: &sfn.StartExecutionOutput{ExecutionArn: &arn},
	}

	cfg := &types.StepFunctionTriggerConfig{
		StateMachineARN: "arn:aws:states:us-east-1:123:stateMachine:sm",
		Arguments:       map[string]string{"key": "value"},
		Run:             types.RunIdentity{RunID: "exec-2"},
	}

	meta, err := ExecuteSFN(context.Background(), cfg, client)
	require.NoError(t, err)
	assert.Equal(t, arn, meta["sfn_execution_arn"])
}

func TestExecuteSFN_MissingARN(t *testing.T) {
	client := &mockSFNClient{}
	cfg := &types.StepFunctionTriggerConfig{}
	_, err := ExecuteSFN(context.Background(), cfg, client)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "stateMachineArn is required")
}

func TestExecuteSFN_APIError(t *testing.T) {
	client := &mockSFNClient{startErr: assert.AnError}
	cfg := &types.StepFunctionTriggerConfig{
		StateMachineARN: "arn:aws:states:us-east-1:123:stateMachine:sm",
		Run:             types.RunIdentity{RunID: "exec-1"},
	}
	_, err := ExecuteSFN(context.Background(), cfg, client)
	assert.Error(t, err)
	assert.Contains(t, err.Error(), "StartExecution failed")
}

// The run ID is the execution name, so a Trigger retry of a start whose
// response was lost names the same execution instead of starting another.
func TestExecuteSFN(t *testing.T) {
	const smARN = "arn:aws:states:us-east-1:123:stateMachine:sm"
	const runID = "p-stream-2026-03-01T05-1772341200-r1"

	t.Run("SendsRunIDAsName", func(t *testing.T) {
		execARN := "arn:aws:states:us-east-1:123:execution:sm:" + runID
		client := &mockSFNClient{startOut: &sfn.StartExecutionOutput{ExecutionArn: &execARN}}
		meta, err := ExecuteSFN(context.Background(), &types.StepFunctionTriggerConfig{
			StateMachineARN: smARN, Run: types.RunIdentity{RunID: runID},
		}, client)
		require.NoError(t, err)
		require.NotNil(t, client.startIn)
		assert.Equal(t, runID, aws.ToString(client.startIn.Name))
		assert.Equal(t, execARN, meta["sfn_execution_arn"])
	})

	t.Run("RunIDRequired", func(t *testing.T) {
		client := &mockSFNClient{}
		_, err := ExecuteSFN(context.Background(), &types.StepFunctionTriggerConfig{StateMachineARN: smARN}, client)
		require.EqualError(t, err, "step-function trigger: run ID is required for the execution name")
		assert.Nil(t, client.startIn, "nothing may be started without a name")
	})

	// The execution already exists: it closed, or its input differs because
	// the config changed between attempts. Either way this run launched it.
	t.Run("AlreadyExistsCountsAsLaunched", func(t *testing.T) {
		client := &mockSFNClient{startErr: &sfntypes.ExecutionAlreadyExists{Message: aws.String("Execution Already Exists")}}
		meta, err := ExecuteSFN(context.Background(), &types.StepFunctionTriggerConfig{
			StateMachineARN: smARN, Run: types.RunIdentity{RunID: runID},
		}, client)
		require.NoError(t, err)
		assert.Equal(t, "arn:aws:states:us-east-1:123:execution:sm:"+runID, meta["sfn_execution_arn"])
	})

	// An execution started through a version or alias has the unqualified
	// execution ARN, in the state machine's partition.
	t.Run("AliasARNGivesExecutionARN", func(t *testing.T) {
		for _, tt := range []struct{ smARN, want string }{
			{"arn:aws:states:us-east-1:123:stateMachine:sm:PROD", "arn:aws:states:us-east-1:123:execution:sm:" + runID},
			{"arn:aws:states:us-east-1:123:stateMachine:sm:7", "arn:aws:states:us-east-1:123:execution:sm:" + runID},
			{"arn:aws-us-gov:states:us-gov-west-1:123:stateMachine:sm", "arn:aws-us-gov:states:us-gov-west-1:123:execution:sm:" + runID},
		} {
			client := &mockSFNClient{startErr: &sfntypes.ExecutionAlreadyExists{}}
			meta, err := ExecuteSFN(context.Background(), &types.StepFunctionTriggerConfig{
				StateMachineARN: tt.smARN, Run: types.RunIdentity{RunID: runID},
			}, client)
			require.NoError(t, err, tt.smARN)
			assert.Equal(t, tt.want, meta["sfn_execution_arn"], tt.smARN)
		}
	})

	t.Run("AlreadyExistsWithUnparsableARNFails", func(t *testing.T) {
		client := &mockSFNClient{startErr: &sfntypes.ExecutionAlreadyExists{}}
		_, err := ExecuteSFN(context.Background(), &types.StepFunctionTriggerConfig{
			StateMachineARN: "arn:aws:states:us-east-1:123:activity:a", Run: types.RunIdentity{RunID: runID},
		}, client)
		require.Error(t, err)
		var exists *sfntypes.ExecutionAlreadyExists
		assert.ErrorAs(t, err, &exists)
	})
}

func TestCheckSFNStatus(t *testing.T) {
	tests := []struct {
		name            string
		status          sfntypes.ExecutionStatus
		expected        RunCheckState
		failureCategory types.FailureCategory
	}{
		{"succeeded", sfntypes.ExecutionStatusSucceeded, RunCheckSucceeded, ""},
		{"failed", sfntypes.ExecutionStatusFailed, RunCheckFailed, types.FailureTransient},
		{"timed_out", sfntypes.ExecutionStatusTimedOut, RunCheckFailed, types.FailureTimeout},
		{"aborted", sfntypes.ExecutionStatusAborted, RunCheckFailed, types.FailureCancelled},
		{"running", sfntypes.ExecutionStatusRunning, RunCheckRunning, ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			client := &mockSFNClient{
				describeOut: &sfn.DescribeExecutionOutput{
					Status: tt.status,
				},
			}

			r := NewRunner(WithSFNClient(client))
			result, err := r.checkSFNStatus(context.Background(), map[string]interface{}{
				"sfn_execution_arn": "arn:aws:states:us-east-1:123:execution:sm:exec-1",
			})
			require.NoError(t, err)
			assert.Equal(t, tt.expected, result.State)
			assert.Equal(t, string(tt.status), result.Message)
			assert.Equal(t, tt.failureCategory, result.FailureCategory)
		})
	}
}

func TestCheckSFNStatus_MissingMetadata(t *testing.T) {
	r := NewRunner()
	result, err := r.checkSFNStatus(context.Background(), map[string]interface{}{})
	require.NoError(t, err)
	assert.Equal(t, RunCheckRunning, result.State)
}
