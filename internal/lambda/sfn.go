package lambda

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"regexp"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/sfn"
	"github.com/dwsmith1983/interlock/pkg/types"
	"github.com/dwsmith1983/interlock/pkg/validation"
)

// JobCheckIntervalEnv names the env var that overrides
// DefaultJobCheckIntervalSec, the wait between job status polls in the SFN
// loop. Only an integer >= 1 takes effect; anything else keeps the default.
const JobCheckIntervalEnv = "JOB_CHECK_INTERVAL_SECONDS"

// RetryDelayMaxEnv names the env var that lowers the cap on the wait before a
// job-failure retry. Only an integer in [1, types.RetryDelayCapSeconds] takes
// effect; a larger one caps nothing.
const RetryDelayMaxEnv = "RETRY_DELAY_MAX_SECONDS"

// SFNInput is the top-level input for the Step Function state machine.
//
// The state machine runs in JSONPath mode: a Parameters reference to a missing
// path raises States.Runtime, which is neither retriable nor catchable by
// Catch: ["States.ALL"]. Every field the ASL dereferences is therefore emitted
// unconditionally (no omitempty), even when empty. Only Config.SLA keeps
// omitempty, because the CheckCancelSLA and CheckSLAForCompleteTriggerFailure
// Choice states use IsPresent on $.config.sla to decide whether to run the
// SLA branch at all.
type SFNInput struct {
	PipelineID        string    `json:"pipelineId"`
	ScheduleID        string    `json:"scheduleId"`
	Date              string    `json:"date"`
	SensorArrivalAt   string    `json:"sensorArrivalAt"`   // RFC3339; empty when unknown
	RetryDelaySeconds int       `json:"retryDelaySeconds"` // 0 unless the execution is a failure retry
	Config            SFNConfig `json:"config"`
}

// SFNConfig holds timing parameters for the SFN evaluation loop and SLA branch.
type SFNConfig struct {
	EvaluationIntervalSeconds int     `json:"evaluationIntervalSeconds"`
	EvaluationWindowSeconds   int     `json:"evaluationWindowSeconds"`
	JobCheckIntervalSeconds   int     `json:"jobCheckIntervalSeconds"`
	JobPollWindowSeconds      int     `json:"jobPollWindowSeconds"`
	SLA                       *SFNSLA `json:"sla,omitempty"`
}

// SFNSLA mirrors types.SLAConfig without omitempty. types.SLAConfig omits every
// empty field, which is what made CancelSLASchedules and
// CancelSLAOnCompleteTriggerFailure fail with States.Runtime for every
// SLA-configured execution.
type SFNSLA struct {
	Deadline         string `json:"deadline"`
	ExpectedDuration string `json:"expectedDuration"`
	MaxDuration      string `json:"maxDuration"`
	Timezone         string `json:"timezone"`
}

// BuildSFNConfig converts a PipelineConfig into the config block for the SFN input.
func BuildSFNConfig(cfg *types.PipelineConfig) SFNConfig {
	// A validated config has no errors here. In an unvalidated one, a value
	// that is not whole seconds of at least 1s gets its default; a window and
	// interval that only fail the checks between them are used as written.
	window, interval, _ := validation.EvaluationTiming(cfg.Schedule.Evaluation)
	sc := SFNConfig{
		EvaluationIntervalSeconds: int(interval / time.Second),
		EvaluationWindowSeconds:   int(window / time.Second),
		JobCheckIntervalSeconds:   resolveJobCheckIntervalSec(),
		JobPollWindowSeconds:      types.DefaultJobPollWindowSeconds,
	}

	if cfg.Job.JobPollWindowSeconds != nil && *cfg.Job.JobPollWindowSeconds > 0 {
		sc.JobPollWindowSeconds = *cfg.Job.JobPollWindowSeconds
	}

	if cfg.SLA != nil {
		tz := cfg.SLA.Timezone
		if tz == "" {
			tz = "UTC"
		}
		sc.SLA = &SFNSLA{
			Deadline:         cfg.SLA.Deadline,
			ExpectedDuration: cfg.SLA.ExpectedDuration,
			MaxDuration:      cfg.SLA.MaxDuration,
			Timezone:         tz,
		}
	}

	return sc
}

// resolveJobCheckIntervalSec returns the JobCheckIntervalEnv value when it is
// an integer >= 1, otherwise DefaultJobCheckIntervalSec.
func resolveJobCheckIntervalSec() int {
	sec, err := strconv.Atoi(os.Getenv(JobCheckIntervalEnv))
	if err != nil || sec < 1 {
		return DefaultJobCheckIntervalSec
	}
	return sec
}

// BuildSFNInput assembles the full Step Functions execution input.
func BuildSFNInput(cfg *types.PipelineConfig, pipelineID, scheduleID, date, sensorArrivalAt string) SFNInput {
	return SFNInput{
		PipelineID:      pipelineID,
		ScheduleID:      scheduleID,
		Date:            date,
		SensorArrivalAt: sensorArrivalAt,
		Config:          BuildSFNConfig(cfg),
	}
}

// retrySuffixRE matches the -r<N> suffix of a failure retry's execution name.
// First runs, reconciler runs and requested reruns end in -<unix seconds> or
// -rerun<attempt>-<unix seconds>, so they never match.
var retrySuffixRE = regexp.MustCompile(`-r(\d+)$`)

// RetriesSoFar is N from the execution name's -r<N> suffix, or 0 without one.
// A suffix too large to parse counts as no retries left.
func RetriesSoFar(name string) int {
	m := retrySuffixRE.FindStringSubmatch(name)
	if m == nil {
		return 0
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return math.MaxInt
	}
	return n
}

// NextExecName names the failure retry after current: its -r<N> suffix is
// replaced by (or, when absent, appended as) -r<N+1>.
func NextExecName(current string) string {
	base := current
	if loc := retrySuffixRE.FindStringIndex(current); loc != nil {
		base = current[:loc[0]]
	}
	return fmt.Sprintf("%s-r%d", base, RetriesSoFar(current)+1)
}

// ExecRetryDelaySeconds is how long the execution named name waits before it
// evaluates: types.RetryDelaySeconds of its retry number, at most
// RetryDelayMaxEnv.
func ExecRetryDelaySeconds(name string) int {
	delay := types.RetryDelaySeconds(RetriesSoFar(name))
	limit, err := strconv.Atoi(os.Getenv(RetryDelayMaxEnv))
	if err != nil || limit < 1 {
		return delay
	}
	return min(delay, limit)
}

// RecordFirstSensorArrival records at as the date's first sensor arrival, the
// start of its relative SLA (sla.maxDuration), unless one is already recorded.
// Call it after taking the trigger lock and before StartSFN, which reads it
// into sensorArrivalAt. A failed write is logged and the run still starts.
func RecordFirstSensorArrival(ctx context.Context, d *Deps, pipelineID, date string, at time.Time) {
	if _, err := d.Store.WriteSensorIfAbsent(ctx, pipelineID, "first-sensor-arrival#"+date, map[string]interface{}{
		"arrivedAt": at.UTC().Format(time.RFC3339),
	}); err != nil {
		d.Logger.WarnContext(ctx, "failed to write first-sensor-arrival",
			"pipelineId", pipelineID, "date", date, "error", err)
	}
}

// StartSFN starts a Step Function execution with a unique execution name.
// The name includes a Unix timestamp suffix to avoid ExecutionAlreadyExists
// errors when a previous execution for the same pipeline/schedule/date failed.
// It is for a date's first start, so it refuses a dry-run pipeline: the callers
// return before it, and this is the last guard.
func StartSFN(ctx context.Context, d *Deps, cfg *types.PipelineConfig, pipelineID, scheduleID, date string) error {
	if cfg.DryRun {
		d.Logger.Warn("StartSFN called for dry-run pipeline, suppressing execution",
			"pipelineId", pipelineID, "schedule", scheduleID, "date", date)
		return nil
	}
	name := fmt.Sprintf("%s-%s-%s-%d", pipelineID, scheduleID, date, d.Now().Unix())
	return StartSFNWithName(ctx, d, cfg, pipelineID, scheduleID, date, name)
}

// StartSFNWithName starts a Step Function execution with a custom execution
// name, which also decides how long a failure retry waits. Retries and reruns
// call it directly: their date started, so it runs whatever cfg.DryRun says.
func StartSFNWithName(ctx context.Context, d *Deps, cfg *types.PipelineConfig, pipelineID, scheduleID, date, name string) error {
	input := BuildSFNInput(cfg, pipelineID, scheduleID, date, "")
	input.RetryDelaySeconds = ExecRetryDelaySeconds(name)

	// Populate sensorArrivalAt for relative SLA passthrough.
	if input.Config.SLA != nil && input.Config.SLA.MaxDuration != "" && d.Store != nil {
		arrivalKey := "first-sensor-arrival#" + date
		arrivalData, readErr := d.Store.GetSensorData(ctx, pipelineID, arrivalKey)
		if readErr != nil {
			d.Logger.WarnContext(ctx, "failed to read first-sensor-arrival for SFN input",
				"pipelineId", pipelineID, "error", readErr)
		} else if arrivalData != nil {
			if at, ok := arrivalData["arrivedAt"].(string); ok {
				input.SensorArrivalAt = at
			}
		}
	}

	payload, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("marshal SFN input: %w", err)
	}

	inputStr := string(payload)

	_, err = d.SFNClient.StartExecution(ctx, &sfn.StartExecutionInput{
		StateMachineArn: &d.StateMachineARN,
		Name:            &name,
		Input:           &inputStr,
	})
	if err != nil {
		return fmt.Errorf("StartExecution: %w", err)
	}
	return nil
}
