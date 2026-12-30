package types

import "time"

// EventDetailType enumerates all EventBridge detail-type values.
type EventDetailType string

const (
	EventSLAWarning              EventDetailType = "SLA_WARNING"
	EventSLABreach               EventDetailType = "SLA_BREACH"
	EventSLAMet                  EventDetailType = "SLA_MET"
	EventValidationExhausted     EventDetailType = "VALIDATION_EXHAUSTED"
	EventEvaluationReleased      EventDetailType = "EVALUATION_RELEASED"
	EventRetryExhausted          EventDetailType = "RETRY_EXHAUSTED"
	EventSFNTimeout              EventDetailType = "SFN_TIMEOUT"
	EventScheduleMissed          EventDetailType = "SCHEDULE_MISSED"
	EventJobTriggered            EventDetailType = "JOB_TRIGGERED"
	EventJobCompleted            EventDetailType = "JOB_COMPLETED"
	EventJobFailed               EventDetailType = "JOB_FAILED"
	EventJobCancelled            EventDetailType = "JOB_CANCELLED"
	EventJobOutcomeUnknown       EventDetailType = "JOB_OUTCOME_UNKNOWN"
	EventJobRunningLong          EventDetailType = "JOB_RUNNING_LONG"
	EventValidationPassed        EventDetailType = "VALIDATION_PASSED"
	EventInfraFailure            EventDetailType = "INFRA_FAILURE"
	EventLateDataArrival         EventDetailType = "LATE_DATA_ARRIVAL"
	EventRerunRejected           EventDetailType = "RERUN_REJECTED"
	EventTriggerRecovered        EventDetailType = "TRIGGER_RECOVERED"
	EventDataDrift               EventDetailType = "DATA_DRIFT"
	EventBaselineCaptureFailed   EventDetailType = "BASELINE_CAPTURE_FAILED"
	EventPipelineExcluded        EventDetailType = "PIPELINE_EXCLUDED"
	EventPostRunBaselineCaptured EventDetailType = "POST_RUN_BASELINE_CAPTURED"
	EventPostRunPassed           EventDetailType = "POST_RUN_PASSED"
	EventPostRunFailed           EventDetailType = "POST_RUN_FAILED"
	EventPostRunDrift            EventDetailType = "POST_RUN_DRIFT"
	EventPostRunSensorMissing    EventDetailType = "POST_RUN_SENSOR_MISSING"
	EventRerunAccepted           EventDetailType = "RERUN_ACCEPTED"
	EventInfraAlarm              EventDetailType = "INFRA_ALARM"
	EventSensorDeadlineExpired   EventDetailType = "SENSOR_DEADLINE_EXPIRED"
	EventIrregularScheduleMissed EventDetailType = "IRREGULAR_SCHEDULE_MISSED"
	EventRelativeSLAWarning      EventDetailType = "RELATIVE_SLA_WARNING"
	EventRelativeSLABreach       EventDetailType = "RELATIVE_SLA_BREACH"
	EventDryRunWouldTrigger      EventDetailType = "DRY_RUN_WOULD_TRIGGER"
	EventDryRunLateData          EventDetailType = "DRY_RUN_LATE_DATA"
	EventDryRunSLAProjection     EventDetailType = "DRY_RUN_SLA_PROJECTION"
	EventDryRunDrift             EventDetailType = "DRY_RUN_DRIFT"
	EventDryRunCompleted         EventDetailType = "DRY_RUN_COMPLETED"
	EventDryRunWouldRerun        EventDetailType = "DRY_RUN_WOULD_RERUN"
	EventDryRunRerunRejected     EventDetailType = "DRY_RUN_RERUN_REJECTED"
	EventDryRunWouldRetry        EventDetailType = "DRY_RUN_WOULD_RETRY"
	EventDryRunRetryExhausted    EventDetailType = "DRY_RUN_RETRY_EXHAUSTED"
	EventWatchdogDegraded        EventDetailType = "WATCHDOG_DEGRADED"
	EventConfigInvalid           EventDetailType = "CONFIG_INVALID"
	// EventSensorInvalid is a trigger or post-run sensor row that names no
	// valid run date, once a day per rule key and defect.
	EventSensorInvalid EventDetailType = "SENSOR_INVALID"
	// EventManualRerunRequired is the first late data or drift on a completed
	// date after its automatic reruns ended, once per reason and completion.
	EventManualRerunRequired EventDetailType = "MANUAL_RERUN_REQUIRED"
	// EventAlertReminder repeats an open problem at its level's interval.
	EventAlertReminder EventDetailType = "ALERT_REMINDER"
	// EventRemindersStopped is a breaker row stopping one problem's reminders.
	EventRemindersStopped EventDetailType = "REMINDERS_STOPPED"
	// EventRunOverdue is a started run that no SLA is watching, still
	// running past its startedAt plus overdueAfter.
	EventRunOverdue EventDetailType = "RUN_OVERDUE"
)

// EventSource is the EventBridge source for all interlock events.
const EventSource = "interlock"

// InterlockEvent is the detail payload for EventBridge events.
type InterlockEvent struct {
	PipelineID string                 `json:"pipelineId"`
	ScheduleID string                 `json:"scheduleId,omitempty"`
	Date       string                 `json:"date,omitempty"`
	Deadline   string                 `json:"deadline,omitempty"`
	Message    string                 `json:"message,omitempty"`
	Timestamp  time.Time              `json:"timestamp"`
	Detail     map[string]interface{} `json:"detail,omitempty"`
	// Criticality is the pipeline's level from the mapping row (rules match
	// detail.criticality); empty when the publisher reads no mapping.
	Criticality string `json:"criticality,omitempty"`
	// Summary is the one-line text SNS targets send; ProblemKey names the
	// problem as pipeline#date#type, empty without a pipeline or a date.
	Summary    string `json:"summary,omitempty"`
	ProblemKey string `json:"problemKey,omitempty"`
	// Problem is set when the publisher tried to open the event's problem
	// row, so the event-sink opens it too in case that write failed.
	Problem bool `json:"problem,omitempty"`
}
