package types

import (
	"fmt"
	"time"
)

// ---------------------------------------------------------------------------
// Key helpers
// ---------------------------------------------------------------------------

// PipelinePK returns the partition key for a given pipeline.
func PipelinePK(pipelineID string) string { return "PIPELINE#" + pipelineID }

// ConfigSK is the sort key for the pipeline configuration record.
const ConfigSK = "CONFIG"

// LiveAttr is the control-table attribute that puts a row on the sparse
// LiveIndex. A CONFIG row carries LiveConfig; one without it is not loaded
// by the config cache. A TRIGGER# row carries LiveRunning while its status is
// RUNNING and nothing otherwise, so the watchdog reads only running rows. A
// PROBLEM# row carries LiveProblem until its problem clears and the row is
// deleted.
const (
	LiveAttr    = "live"
	LiveIndex   = "live"
	LiveConfig  = "CONFIG"
	LiveRunning = "RUNNING"
	LiveProblem = "PROBLEM"
)

// MappingPK and MappingSK key the one mapping row, outside every pipeline's
// PIPELINE# partition and off the live index.
const (
	MappingPK = "INTERLOCK#MAPPING"
	MappingSK = "MAPPING"
)

// SensorSK returns the sort key for a sensor data point.
func SensorSK(key string) string { return "SENSOR#" + key }

// TriggerSK returns the sort key for a trigger record.
func TriggerSK(schedule, date string) string { return "TRIGGER#" + schedule + "#" + date }

// JobSK returns the sort key for a job log record.
func JobSK(schedule, date, timestamp string) string {
	return "JOB#" + schedule + "#" + date + "#" + timestamp
}

// RerunSK returns the sort key for a re-run record.
func RerunSK(schedule, date string, attempt int) string {
	return fmt.Sprintf("RERUN#%s#%s#%d", schedule, date, attempt)
}

// RerunRequestSK returns the sort key for a manual re-run request.
func RerunRequestSK(schedule, date string) string {
	return "RERUN_REQUEST#" + schedule + "#" + date
}

// RunSK returns the sort key for an expected run date. runKey is YYYY-MM-DD,
// or YYYY-MM-DDThh for an hourly run, the same forms as the execution date.
func RunSK(runKey string) string { return "RUN#" + runKey }

// ProblemSK returns the sort key for an open problem: one event type on one
// run date.
func ProblemSK(date, eventType string) string { return "PROBLEM#" + date + "#" + eventType }

// StopRemindersSK returns the sort key of the breaker row that stops one
// problem's reminders: the same date and type as its ProblemSK.
func StopRemindersSK(date, eventType string) string {
	return "STOP_REMINDERS#" + date + "#" + eventType
}

// DryRunSK returns the sort key for a dry-run marker.
func DryRunSK(schedule, date string) string {
	return "DRY_RUN#" + schedule + "#" + date
}

// ---------------------------------------------------------------------------
// Status / event constants
// ---------------------------------------------------------------------------

const (
	// Trigger statuses (control table).
	TriggerStatusRunning     = "RUNNING"
	TriggerStatusCompleted   = "COMPLETED"
	TriggerStatusFailedFinal = "FAILED_FINAL"

	// Job event outcomes (job log table).
	JobEventSuccess               = "success"
	JobEventFail                  = "fail"
	JobEventTimeout               = "timeout"
	JobEventInfraTriggerFailure   = "infra-trigger-failure"
	JobEventInfraTriggerExhausted = "infra-trigger-exhausted"
	JobEventLateDataArrival       = "late-data-arrival" // no longer written; read from older rows
	JobEventRerunAccepted         = "rerun-accepted"
	JobEventRerunRejected         = "rerun-rejected" // no longer written; read from older rows
	JobEventValidationExhausted   = "validation-exhausted"
	JobEventEvaluationReleased    = "evaluation-released" // evaluation ran out before the cutoff; the lock was released
)

// ---------------------------------------------------------------------------
// DynamoDB record types
// ---------------------------------------------------------------------------

// ControlRecord represents a row in the control table.
type ControlRecord struct {
	PK     string                 `dynamodbav:"PK"`
	SK     string                 `dynamodbav:"SK"`
	Config string                 `dynamodbav:"config,omitempty"`
	Data   map[string]interface{} `dynamodbav:"data,omitempty"`
	Status string                 `dynamodbav:"status,omitempty"`
	// TTL is when DynamoDB deletes the row (epoch seconds). Rows that expire
	// carry it (DRY_RUN#, config-invalid markers, and Interlock's own SENSOR#
	// and RERUN_REQUEST# rows); user sensor rows and TRIGGER# rows are written
	// without one.
	TTL int64 `dynamodbav:"ttl,omitempty"`
	// StaleAt is, on a RUNNING TRIGGER# row, the epoch second after which the
	// watchdog treats the run as dead and closes it.
	StaleAt int64 `dynamodbav:"staleAt,omitempty"`
	// StartedAt is when the job last started (RFC3339 UTC), on TRIGGER# rows.
	StartedAt string `dynamodbav:"startedAt,omitempty"`
	// CompletedAt is when the run last completed (RFC3339 UTC), on TRIGGER# rows.
	// Only a success writes it, and each later success overwrites it. A rerun
	// that starts or fails leaves it in place.
	CompletedAt string `dynamodbav:"completedAt,omitempty"`
	// FirstCompletedAt is the time of the date's first successful run (RFC3339
	// UTC), on TRIGGER# rows, kept across reruns.
	FirstCompletedAt string `dynamodbav:"firstCompletedAt,omitempty"`
	// OverdueAfter is, on a TRIGGER# row, the seconds after startedAt by which
	// the run is expected to finish, stamped at each start from the config's sla.
	OverdueAfter int64 `dynamodbav:"overdueAfter,omitempty"`
	// SLAVerdict is, on a TRIGGER# row, the verdict the SLA cancel step
	// recorded for the date, SLA_MET or SLA_BREACH. The step publishes only
	// SLA_MET. The first one is kept, and a rerun of the date records none.
	SLAVerdict string `dynamodbav:"slaVerdict,omitempty"`
}

// RunRecord is one expected run of a pipeline, a RUN# row: its run key
// (YYYY-MM-DD or YYYY-MM-DDThh) and the instants, in UTC, its checks use. A
// zero StartBy or CutoffAt, or a nil SLA time, means the run has none.
// ScheduledFrom is a hash of the config fields the times came from.
type RunRecord struct {
	RunKey                    string
	StartBy, CutoffAt         time.Time
	SLAWarningAt, SLABreachAt *time.Time
	ScheduledFrom             string
}

// JobLogRecord represents a row in the job log table (append-only).
type JobLogRecord struct {
	PK       string `dynamodbav:"PK"`
	SK       string `dynamodbav:"SK"`
	Event    string `dynamodbav:"event"`
	Error    string `dynamodbav:"error,omitempty"`
	Duration int64  `dynamodbav:"duration,omitempty"`
	RunID    string `dynamodbav:"runId,omitempty"`
	TTL      int64  `dynamodbav:"ttl,omitempty"`
	Category string `dynamodbav:"category,omitempty"`
}

// RerunRecord represents a row in the re-run table (append-only).
type RerunRecord struct {
	PK             string    `dynamodbav:"PK"`
	SK             string    `dynamodbav:"SK"`
	Reason         string    `dynamodbav:"reason"`
	TriggeredAt    time.Time `dynamodbav:"triggeredAt"`
	SourceJobEvent string    `dynamodbav:"sourceJobEvent,omitempty"`
	TTL            int64     `dynamodbav:"ttl,omitempty"`
}
