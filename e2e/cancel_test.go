//go:build e2e

package e2e

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sfn"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// The job is a Step Functions execution parked in a Wait state, and the test
// stops it as an operator would. With job.maxRetries 1 the ABORTED job ends
// the date FAILED_FINAL: one launch, one JOB_CANCELLED (Slack and the
// pipeline's SNS level, critical as it is unmapped), no JOB_FAILED, no
// RETRY_EXHAUSTED and no -r1 execution. A RERUN_REQUEST then launches the
// job again, now a Pass state, and the date completes.
func TestScenarioJobCancelled(t *testing.T) {
	const id = "job-cancelled"
	_, date := startDay(t)
	sm := createJobStateMachine(t, id, `{"StartAt":"Hold","States":{"Hold":{"Type":"Wait","Seconds":3600,"End":true}}}`)
	cfg := scenarioConfig(id)
	cfg.Job = types.JobConfig{Type: types.TriggerStepFunction, MaxRetries: 1,
		Config: map[string]interface{}{"stateMachineArn": sm}}
	putConfig(t, cfg)
	jt, vp, jc := string(types.EventJobTriggered), string(types.EventValidationPassed), string(types.EventJobCompleted)
	cancelled, accepted := string(types.EventJobCancelled), string(types.EventRerunAccepted)

	writeReady(t, id, date)
	job := waitJobExecutions(t, sm, 1)[0]
	ctx, cancel := callCtx()
	_, err := sfnAPI.StopExecution(ctx, &sfn.StopExecutionInput{ExecutionArn: job.ExecutionArn})
	cancel()
	if err != nil {
		t.Fatalf("stop the job execution: %v", err)
	}
	waitFor(t, settleTimeout, id+" trigger row FAILED_FINAL", func() bool {
		return triggerStatus(t, id, date) == types.TriggerStatusFailedFinal
	})
	runs := executionNames(t, id+"-")
	if len(runs) != 1 {
		t.Fatalf("%s executions = %v, want one", id, runs)
	}
	waitExecutionDone(t, runs[0])
	waitEvents(t, id, date, map[string]int{jt: 2, vp: 1, cancelled: 1}, []string{vp, cancelled})
	if rows := jobRows(t, id); len(rows) != 1 || rows[0].Event != types.JobEventFail || rows[0].Category != string(types.FailureCancelled) {
		t.Fatalf("%s job log = %+v, want one fail row with category CANCELLED", id, rows)
	}
	if got := executionNames(t, id+"-"); len(got) != 1 {
		t.Fatalf("%s executions = %v, want only %s (no retry)", id, got, runs[0])
	}
	if got := waitJobExecutions(t, sm, 1); len(got) != 1 {
		t.Fatalf("job executions = %d, want 1", len(got))
	}
	waitAlerts(t, id, date, alert{id, date, cancelled})
	waitSNS(t, types.LevelCritical, id, date, snsSummary(types.LevelCritical, id, cancelled, date))

	ctx, cancel = callCtx()
	_, err = sfnAPI.UpdateStateMachine(ctx, &sfn.UpdateStateMachineInput{StateMachineArn: aws.String(sm),
		Definition: aws.String(`{"StartAt":"Done","States":{"Done":{"Type":"Pass","End":true}}}`)})
	cancel()
	if err != nil {
		t.Fatalf("update the job state machine: %v", err)
	}
	putItem(t, map[string]ddbtypes.AttributeValue{
		"PK":          &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(id)},
		"SK":          &ddbtypes.AttributeValueMemberS{Value: types.RerunRequestSK(cronScheduleID, date)},
		"reason":      &ddbtypes.AttributeValueMemberS{Value: "manual"},
		"requestedAt": &ddbtypes.AttributeValueMemberS{Value: mockNow(t).UTC().Format(time.RFC3339)},
	})
	waitCompleted(t, id, date)
	waitEvents(t, id, date, map[string]int{jt: 3, vp: 2, cancelled: 1, accepted: 1, jc: 1}, []string{cancelled, accepted, jc})
	if got, want := jobEvents(t, id), []string{types.JobEventFail, types.JobEventRerunAccepted, types.JobEventSuccess}; !slices.Equal(got, want) {
		t.Fatalf("%s job log = %v, want %v", id, got, want)
	}
	if got := waitJobExecutions(t, sm, 2); len(got) != 2 {
		t.Fatalf("job executions = %d, want 2", len(got))
	}
	for _, name := range executionNames(t, id+"-") {
		if strings.HasSuffix(name, "-r1") {
			t.Fatalf("%s execution %s is a retry, want none", id, name)
		}
	}
	waitAlerts(t, id, date, alert{id, date, cancelled}, alert{id, date, accepted}, alert{id, date, jc})
	waitSNS(t, types.LevelCritical, id, date, snsSummary(types.LevelCritical, id, cancelled, date))
}

// createJobStateMachine creates a state machine for a step-function job and
// deletes it when the test ends, so a rerun against a kept stack does not see
// this run's executions. It returns the state machine's ARN.
func createJobStateMachine(t *testing.T, id, definition string) string {
	t.Helper()
	ctx, cancel := callCtx()
	sm, err := sfnAPI.CreateStateMachine(ctx, &sfn.CreateStateMachineInput{
		Name:       aws.String(prefix + "-" + id),
		Definition: aws.String(definition),
		RoleArn:    aws.String("arn:aws:iam::000000000000:role/" + id),
	})
	cancel()
	if err != nil {
		t.Fatalf("create the job state machine: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := callCtx()
		defer cancel()
		_, err := sfnAPI.DeleteStateMachine(ctx, &sfn.DeleteStateMachineInput{StateMachineArn: sm.StateMachineArn})
		var notFound *sfntypes.StateMachineDoesNotExist
		if err != nil && !errors.As(err, &notFound) {
			t.Errorf("delete the job state machine: %v", err)
		}
	})
	return aws.ToString(sm.StateMachineArn)
}

// waitJobExecutions waits until the job state machine has at least n
// executions and returns them all.
func waitJobExecutions(t *testing.T, sm string, n int) []sfntypes.ExecutionListItem {
	t.Helper()
	var execs []sfntypes.ExecutionListItem
	waitFor(t, settleTimeout, "job executions", func() bool {
		ctx, cancel := callCtx()
		defer cancel()
		out, err := sfnAPI.ListExecutions(ctx, &sfn.ListExecutionsInput{StateMachineArn: aws.String(sm)})
		if err != nil {
			t.Fatalf("list job executions: %v", err)
		}
		execs = out.Executions
		return len(execs) >= n
	})
	return execs
}
