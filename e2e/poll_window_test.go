//go:build e2e

package e2e

import (
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// The job is a Step Functions execution that waits 120 s, so it is still
// running when its 60 s poll window passes. With job.maxRetries 1 a timeout
// would start a -r1 retry; instead the run sends one JOB_RUNNING_LONG (Slack
// only, nothing to the pipeline's critical SNS topic), keeps polling with a
// growing interval and takes the job's success: JOB_COMPLETED, the trigger row
// COMPLETED, one job execution, no JOB_FAILED and no retry execution.
func TestScenarioJobRunsPastPollWindow(t *testing.T) {
	const id = "poll-window"
	_, date := startDay(t)
	sm := createJobStateMachine(t, id, `{"StartAt":"Hold","States":{"Hold":{"Type":"Wait","Seconds":120,"End":true}}}`)
	window := 60
	cfg := scenarioConfig(id)
	cfg.Job = types.JobConfig{Type: types.TriggerStepFunction, MaxRetries: 1, JobPollWindowSeconds: &window,
		Config: map[string]interface{}{"stateMachineArn": sm}}
	putConfig(t, cfg)
	jt, vp, jc := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)
	long := string(types.EventJobRunningLong)

	writeReady(t, id, date)
	job := waitJobExecutions(t, sm, 1)[0]
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, long: 1}, []string{vp, long})
	ctx, cancel := callCtx()
	out, err := sfnAPI.DescribeExecution(ctx, &sfn.DescribeExecutionInput{ExecutionArn: job.ExecutionArn})
	cancel()
	if err != nil || out.Status != sfntypes.ExecutionStatusRunning {
		t.Fatalf("job execution at %s = %+v (%v), want it still running", long, out, err)
	}

	waitCompleted(t, id, date)
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, long: 1, jc: 1}, []string{vp, long, jc})
	runs := executionNames(t, id+"-")
	if len(runs) != 1 {
		t.Fatalf("%s executions = %v, want one (no retry)", id, runs)
	}
	// A step-function run ID is the job execution's ARN.
	assertDetails(t, id, date, long, map[string]any{"runId": aws.ToString(job.ExecutionArn), "pollWindowSeconds": float64(window)})
	if rows := jobRows(t, id); len(rows) != 1 || rows[0].Event != types.JobEventSuccess {
		t.Fatalf("%s job log = %+v, want one success row", id, rows)
	}
	if got := waitJobExecutions(t, sm, 1); len(got) != 1 {
		t.Fatalf("job executions = %d, want 1", len(got))
	}
	waitAlerts(t, id, date, alert{id, date, long}, alert{id, date, jc})
	waitSNS(t, types.LevelCritical, id, date)
}
