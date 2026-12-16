// Package types defines the public domain types for the Interlock STAMP-based safety framework.
package types

// TriggerType defines how a pipeline is triggered.
type TriggerType string

// TriggerType values enumerate the supported pipeline trigger mechanisms.
const (
	TriggerHTTP          TriggerType = "http"
	TriggerAirflow       TriggerType = "airflow"
	TriggerGlue          TriggerType = "glue"
	TriggerEMR           TriggerType = "emr"
	TriggerEMRServerless TriggerType = "emr-serverless"
	TriggerDatabricks    TriggerType = "databricks"
	TriggerStepFunction  TriggerType = "step-function"
	TriggerLambda        TriggerType = "lambda"
)

// FailureCategory classifies why a trait evaluation or trigger failed.
type FailureCategory string

const (
	FailureTransient FailureCategory = "TRANSIENT"
	FailurePermanent FailureCategory = "PERMANENT"
	FailureTimeout   FailureCategory = "TIMEOUT"
	// FailureOutcomeUnknown: the job may still be running and its result is
	// lost, so running it again could run it twice. It is never retried.
	FailureOutcomeUnknown FailureCategory = "OUTCOME_UNKNOWN"
	// FailureCancelled: the job was cancelled, by a person or by its
	// platform. It ends the date and is never retried.
	FailureCancelled FailureCategory = "CANCELLED"
)
