package lambda

import (
	"context"
	"encoding/json"
	"net/http"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// StreamEvent is the DynamoDB stream event input.
type StreamEvent = events.DynamoDBEvent

// SFNAPI is the subset of the Step Functions client that StartSFN and
// StartSFNWithName use to start pipeline executions (from the stream-router,
// orchestrator and watchdog).
type SFNAPI interface {
	StartExecution(ctx context.Context, input *sfn.StartExecutionInput, opts ...func(*sfn.Options)) (*sfn.StartExecutionOutput, error)
}

// EventBridgeAPI is the subset of the EventBridge client used for publishing events.
type EventBridgeAPI interface {
	PutEvents(ctx context.Context, input *eventbridge.PutEventsInput, opts ...func(*eventbridge.Options)) (*eventbridge.PutEventsOutput, error)
}

// TriggerExecutor abstracts trigger execution for testing.
type TriggerExecutor interface {
	Execute(ctx context.Context, cfg *types.TriggerConfig) (map[string]interface{}, error)
}

// StatusChecker abstracts job status polling for testing.
type StatusChecker interface {
	CheckStatus(ctx context.Context, triggerType types.TriggerType, metadata map[string]interface{}, headers map[string]string) (StatusResult, error)
}

// SchedulerAPI is the subset of the EventBridge Scheduler client used for SLA timers.
type SchedulerAPI interface {
	CreateSchedule(ctx context.Context, input *scheduler.CreateScheduleInput, opts ...func(*scheduler.Options)) (*scheduler.CreateScheduleOutput, error)
	DeleteSchedule(ctx context.Context, input *scheduler.DeleteScheduleInput, opts ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error)
}

// SQSAPI is the subset of the SQS client the alert-dispatcher uses to delay a
// message's next delivery.
type SQSAPI interface {
	ChangeMessageVisibility(ctx context.Context, input *sqs.ChangeMessageVisibilityInput, opts ...func(*sqs.Options)) (*sqs.ChangeMessageVisibilityOutput, error)
}

// HTTPDoer abstracts HTTP client for testing.
type HTTPDoer interface {
	Do(req *http.Request) (*http.Response, error)
}

// StatusResult is a normalized job status from the trigger runner.
type StatusResult struct {
	State           string // "succeeded", "failed", "running"
	Message         string
	FailureCategory types.FailureCategory // TRANSIENT, PERMANENT, TIMEOUT, CANCELLED, or empty
}

// OrchestratorInput is the input to the orchestrator Lambda from Step Functions.
type OrchestratorInput struct {
	Mode          string                 `json:"mode"` // evaluate, trigger, check-job, validation-exhausted, trigger-exhausted, infra-failure, complete-trigger, job-running-long
	PipelineID    string                 `json:"pipelineId"`
	ScheduleID    string                 `json:"scheduleId"`
	Date          string                 `json:"date"`
	RunID         string                 `json:"runId,omitempty"`
	ExecutionName string                 `json:"executionName,omitempty"` // $$.Execution.Name, the trigger mode's run ID for jobs that report their own result
	Event         string                 `json:"event,omitempty"`         // job event for complete-trigger (success, fail, timeout)
	Metadata      map[string]interface{} `json:"metadata,omitempty"`      // trigger metadata for status polling
	ErrorInfo     map[string]interface{} `json:"errorInfo,omitempty"`     // error details from SFN Catch

	ExecutionStartedAt string `json:"executionStartedAt,omitempty"` // $$.Execution.StartTime (RFC3339), for infra-failure
	PollWindowSeconds  int    `json:"pollWindowSeconds,omitempty"`  // $.config.jobPollWindowSeconds, for job-running-long
}

// OrchestratorOutput is the output of the orchestrator Lambda.
type OrchestratorOutput struct {
	Mode     string                 `json:"mode"`
	Status   string                 `json:"status,omitempty"` // evaluate: "passed", "not_ready", "error" or "cutoff"; validation-exhausted: "released", "exhausted" or "cutoff"
	Results  interface{}            `json:"results,omitempty"`
	RunID    string                 `json:"runId"` // always emitted: SFN CheckJob dereferences $.triggerResult.runId
	JobType  string                 `json:"jobType,omitempty"`
	Event    string                 `json:"event,omitempty"` // success, fail, timeout
	Error    string                 `json:"error,omitempty"`
	Metadata map[string]interface{} `json:"metadata,omitzero"` // nil is omitted, an empty map is emitted as {}: CheckJob dereferences $.triggerResult.metadata

	NextExecution string `json:"nextExecution,omitempty"` // complete-trigger: the retry it started
}

// SLAMonitorInput is the input to the SLA monitor Lambda.
type SLAMonitorInput struct {
	Mode             string `json:"mode"` // fire-alert, cancel
	PipelineID       string `json:"pipelineId"`
	ScheduleID       string `json:"scheduleId"`
	Date             string `json:"date"`
	AlertType        string `json:"alertType,omitempty"`        // SLA_WARNING, SLA_BREACH (fire-alert)
	Deadline         string `json:"deadline,omitempty"`         // "HH:MM" or ":MM"
	ExpectedDuration string `json:"expectedDuration,omitempty"` // e.g. "30m"
	MaxDuration      string `json:"maxDuration,omitempty"`      // e.g. "2h"; relative SLA
	SensorArrivalAt  string `json:"sensorArrivalAt,omitempty"`  // RFC3339; T=0 for relative SLA
	Timezone         string `json:"timezone,omitempty"`
	WarningAt        string `json:"warningAt,omitempty"` // RFC3339, passed to cancel mode
	BreachAt         string `json:"breachAt,omitempty"`  // RFC3339, passed to cancel mode
	Status           string `json:"status,omitempty"`    // cancel: how this execution's run ended, COMPLETED or FAILED_FINAL
}

// SLAMonitorOutput is the output of the SLA monitor Lambda.
type SLAMonitorOutput struct {
	WarningAt string `json:"warningAt,omitempty"`
	BreachAt  string `json:"breachAt,omitempty"`
	AlertType string `json:"alertType,omitempty"`
	FiredAt   string `json:"firedAt,omitempty"`
}

// EventBridgeInput represents the envelope of an EventBridge event.
type EventBridgeInput struct {
	Source     string          `json:"source"`
	DetailType string          `json:"detail-type"`
	Detail     json.RawMessage `json:"detail"`
}
