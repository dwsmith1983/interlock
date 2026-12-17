package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"time"

	"github.com/aws/aws-lambda-go/events"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/trigger"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// manualRerunHint is the action a manual-rerun event asks for.
const manualRerunHint = "Check the new data, then rerun by writing a manual RERUN_REQUEST row for this date (its keys are in the event's rerunRequest field)."

// maxManualRerunSensorData is the most sensor data, as JSON bytes, a
// manual-rerun event carries in each of sensorData and baseline.
const maxManualRerunSensorData = 32 * 1024

// manualRerunInput is what the place that stopped an automatic rerun knows
// about it: the request reason (late-data or data-drift), where it came from
// (sensor or rerun-request), the bound that stopped it (the endedBy label of
// logAutoRerunEnded, or blockedByDriftBudget with the date's rerunCount and
// the budget), the late sensor write or the request's time, and now. For
// drift, drift holds its numbers (postRunDrift) and baseline the entry the
// write was compared with.
type manualRerunInput struct {
	reason, source, blockedBy string
	rerunCount, budget        int
	sensorKey                 string
	sensorData                map[string]interface{}
	arrivedAt                 time.Time
	requestedAt               string
	now                       time.Time
	drift, baseline           map[string]interface{}
}

// recordManualRerunRequired publishes MANUAL_RERUN_REQUIRED the first time an
// automatic rerun of the date's completion tr is stopped for in.reason. Each
// later time is only logged, and the open problem row's reminders repeat the
// alert. A date whose latest job outcome is not a success, tr without a
// completion time, or a calendar-excluded date (a manual rerun of it is
// refused) gets nothing, and false is returned; otherwise true. A failed
// publish is returned so the record is retried. The marker
// manual-rerun-alert-<reason>#<date> keeps the completion alerted for and is
// written only after a publish succeeds. Other failures are logged.
func recordManualRerunRequired(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, schedule, date string,
	tr *types.ControlRecord, job *types.JobLogRecord, in manualRerunInput) (bool, error) {
	if lambda.AutoRerunEnd(cfg, tr).IsZero() || job == nil || job.Event != types.JobEventSuccess || lambda.IsExcludedDate(cfg, date) {
		return false, nil
	}
	markerKey := "manual-rerun-alert-" + in.reason + "#" + date
	marker, err := d.Store.GetSensorData(ctx, pipelineID, markerKey)
	if err != nil {
		d.Logger.WarnContext(ctx, "failed to read manual rerun alert marker, alerting as if absent",
			"pipelineId", pipelineID, "date", date, "error", err)
	}
	if marker != nil && marker["completedAt"] == tr.CompletedAt {
		d.Logger.InfoContext(ctx, "manual rerun already required for this completion",
			"pipelineId", pipelineID, "schedule", schedule, "date", date, "reason", in.reason,
			"source", in.source, "blockedBy", in.blockedBy)
		return true, nil
	}
	cause := fmt.Sprintf(" after automatic reruns ended (%s)", in.blockedBy)
	if in.blockedBy == blockedByDriftBudget {
		cause = fmt.Sprintf(", drift rerun limit reached (%d/%d)", in.rerunCount, in.budget)
	}
	msg := fmt.Sprintf("manual rerun required for %s: %s%s", pipelineID, in.reason, cause)
	if err := lambda.PublishEvent(ctx, d, string(types.EventManualRerunRequired), pipelineID, schedule, date, msg,
		manualRerunDetail(d, cfg, pipelineID, schedule, date, tr, job, in)); err != nil {
		return true, fmt.Errorf("publish %s for %q/%s: %w", types.EventManualRerunRequired, pipelineID, date, err)
	}
	if err := d.Store.WriteSensor(ctx, pipelineID, markerKey, map[string]interface{}{
		"completedAt": tr.CompletedAt, "alertedAt": in.now.UTC().Format(time.RFC3339)}); err != nil {
		d.Logger.WarnContext(ctx, "failed to write manual rerun alert marker", "pipelineId", pipelineID, "date", date, "error", err)
	}
	return true, nil
}

// manualRerunDetail is the detail of a manual-rerun event: why and how the
// automatic rerun stopped, the job and its last run, the late data or the
// request, the drift, and the request row a person writes to rerun. A value
// that is unknown is left out, and so is sensor data or a baseline over
// maxManualRerunSensorData. A spent drift budget gives rerunCount and budget
// in place of maxAutoRerunAge and watchWindow, which did not stop it.
func manualRerunDetail(d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, schedule, date string,
	tr *types.ControlRecord, job *types.JobLogRecord, in manualRerunInput) map[string]interface{} {
	completed, _ := time.Parse(time.RFC3339, tr.CompletedAt) // parseable: AutoRerunEnd is not zero
	detail := map[string]interface{}{
		"reason": in.reason, "blockedBy": in.blockedBy, "source": in.source, "jobType": string(cfg.Job.Type),
		"completedAt": tr.CompletedAt, "finishedAgo": in.now.Sub(completed).String(),
		"rerunRequest": map[string]interface{}{"table": d.Store.ControlTable, "PK": types.PipelinePK(pipelineID),
			"SK": types.RerunRequestSK(schedule, date), "reason": "manual"},
		"actionHint": manualRerunHint,
	}
	if in.blockedBy == blockedByDriftBudget {
		detail["rerunCount"], detail["budget"] = in.rerunCount, in.budget
	} else {
		detail["maxAutoRerunAge"] = lambda.MaxAutoRerunAge(cfg).String()
		detail["watchWindow"] = lambda.PostRunWatchEnd(cfg, tr).Sub(completed).String()
	}
	if ids := jobIdentifiers(cfg); len(ids) > 0 {
		detail["job"] = ids
	}
	for k, v := range map[string]string{"lastRunId": job.RunID, "startedAt": tr.StartedAt, "requestedAt": in.requestedAt, "sensorKey": in.sensorKey} {
		if v != "" {
			detail[k] = v
		}
	}
	if !in.arrivedAt.IsZero() {
		detail["arrivedAt"] = in.arrivedAt.UTC().Format(time.RFC3339)
	}
	maps.Copy(detail, in.drift)
	for k, v := range map[string]map[string]interface{}{"sensorData": in.sensorData, "baseline": in.baseline} {
		if v == nil {
			continue
		}
		if data, err := json.Marshal(v); err != nil || len(data) > maxManualRerunSensorData {
			detail[k+"Omitted"] = true
		} else {
			detail[k] = v
		}
	}
	return detail
}

// requireManualRerunOnRequest records a manual rerun for an automatic
// request (in, with its reason and blockedBy set) that was skipped because
// automatic reruns ended or the drift rerun budget is spent, reading the
// date's latest job outcome for it. It reports whether the date asks for a
// manual rerun (recordManualRerunRequired). A failed read or publish is
// returned so the stream retries the request.
func requireManualRerunOnRequest(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, schedule, date string,
	tr *types.ControlRecord, in manualRerunInput, record events.DynamoDBEventRecord) (bool, error) {
	job, err := d.Store.GetLatestJobOutcome(ctx, pipelineID, schedule, date)
	if err != nil {
		return false, fmt.Errorf("get latest job outcome for %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	in.source, in.now = "rerun-request", d.Now()
	if r, ok := record.Change.NewImage["requestedAt"]; ok && r.DataType() == events.DataTypeString {
		in.requestedAt = r.String()
	}
	return recordManualRerunRequired(ctx, d, cfg, pipelineID, schedule, date, tr, job, in)
}

// requireManualRerunOnDrift records a manual rerun for a drifted post-run
// write (write, with its drift, baseline and blockedBy set), reading the
// date's latest job outcome for it. A failed read or publish is returned so
// the stream retries the record.
func requireManualRerunOnDrift(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, pipelineID, schedule, date string,
	tr *types.ControlRecord, write manualRerunInput) error {
	job, err := d.Store.GetLatestJobOutcome(ctx, pipelineID, schedule, date)
	if err != nil {
		return fmt.Errorf("get latest job outcome for %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	write.reason, write.source = "data-drift", "sensor"
	_, err = recordManualRerunRequired(ctx, d, cfg, pipelineID, schedule, date, tr, job, write)
	return err
}

// jobIdentifiers names the job a pipeline launches with an allowlist of its
// job.config fields: never headers, bodies, payloads, arguments or tokens,
// and URLs without user info, query or fragment. It is nil for a config that
// does not decode.
func jobIdentifiers(cfg *types.PipelineConfig) map[string]string {
	unmarshal, ok := lambda.TriggerUnmarshalers[cfg.Job.Type]
	if !ok {
		return nil
	}
	data, err := json.Marshal(cfg.Job.Config)
	tc := types.TriggerConfig{Type: cfg.Job.Type}
	if err != nil || unmarshal(data, &tc) != nil {
		return nil
	}
	ids := map[string]string{}
	add := func(kv ...string) {
		for i := 0; i+1 < len(kv); i += 2 {
			if kv[i+1] != "" {
				ids[kv[i]] = kv[i+1]
			}
		}
	}
	switch {
	case tc.HTTP != nil:
		add("url", trigger.StripURL(tc.HTTP.URL), "method", tc.HTTP.Method)
	case tc.Airflow != nil:
		add("url", trigger.StripURL(tc.Airflow.URL), "dagId", tc.Airflow.DagID)
	case tc.Glue != nil:
		add("jobName", tc.Glue.JobName)
	case tc.EMR != nil:
		add("clusterId", tc.EMR.ClusterID, "stepName", tc.EMR.StepName)
	case tc.EMRServerless != nil:
		add("applicationId", tc.EMRServerless.ApplicationID, "jobName", tc.EMRServerless.JobName)
	case tc.Databricks != nil:
		add("workspaceUrl", trigger.StripURL(tc.Databricks.WorkspaceURL), "jobId", tc.Databricks.JobID)
	case tc.StepFunction != nil:
		add("stateMachineArn", tc.StepFunction.StateMachineARN)
	case tc.Lambda != nil:
		add("functionName", tc.Lambda.FunctionName)
	}
	return ids
}
