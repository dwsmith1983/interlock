package orchestrator_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/lambda/orchestrator"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/internal/trigger"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// launchMark returns the trigger row's launching mark, "" when absent.
func launchMark(t *testing.T, mem *storetest.Mem) string {
	t.Helper()
	return strAttr(t, mem.Get("control", types.PipelinePK("p"), types.TriggerSK("s", ctDate)), "launching")
}

// setLaunchMark marks the trigger row as launching for run, as an earlier
// attempt that stopped after marking leaves it.
func setLaunchMark(t *testing.T, d *lambda.Deps, run string) {
	t.Helper()
	if err := d.Store.MarkTriggerStarted(context.Background(), "p", "s", ctDate, d.Now(), run, 0); err != nil {
		t.Fatalf("MarkTriggerStarted: %v", err)
	}
}

// jobRows returns the job log rows written for run ctExec.
func jobRows(t *testing.T, mem *storetest.Mem) []map[string]ddbtypes.AttributeValue {
	t.Helper()
	return slices.DeleteFunc(mem.Items("joblog"), func(item map[string]ddbtypes.AttributeValue) bool { return strAttr(t, item, "runId") != ctExec })
}

// assertEndsFinal follows a trigger result through the states after Trigger:
// HasTriggerResult needs runId and an object metadata, CheckJob must read
// the run's fail row, and CompleteTrigger must end the date FAILED_FINAL
// without starting another execution.
func assertEndsFinal(t *testing.T, d *lambda.Deps, rec *recorder, out lambda.OrchestratorOutput) {
	t.Helper()
	ctx := context.Background()
	data, err := json.Marshal(out)
	if err != nil || !strings.Contains(string(data), `"runId":"`+ctExec+`"`) || !strings.Contains(string(data), `"metadata":{}`) {
		t.Fatalf("trigger result %s (%v); want runId %s and an empty metadata object", data, err, ctExec)
	}
	check, err := orchestrator.HandleOrchestrator(ctx, d, lambda.OrchestratorInput{
		Mode: "check-job", PipelineID: "p", ScheduleID: "s", Date: ctDate, RunID: out.RunID, Metadata: out.Metadata,
	})
	if err != nil || check.Event != types.JobEventFail {
		t.Fatalf("check-job = %+v, %v; want event fail", check, err)
	}
	done, err := orchestrator.HandleOrchestrator(ctx, d, lambda.OrchestratorInput{
		Mode: "complete-trigger", PipelineID: "p", ScheduleID: "s", Date: ctDate,
		RunID: out.RunID, Event: check.Event, ExecutionName: ctExec,
	})
	if err != nil || done.Status != types.TriggerStatusFailedFinal || len(rec.started) != 0 {
		t.Errorf("complete-trigger = %+v, %v, started %v; want FAILED_FINAL and no new execution", done, err, rec.started)
	}
}

func TestHandleTrigger(t *testing.T) {
	glueJob := types.JobConfig{Type: types.TriggerGlue, Config: map[string]interface{}{"jobName": "etl"}, MaxRetries: 2}
	emrJob := types.JobConfig{Type: types.TriggerEMR, Config: map[string]interface{}{"clusterId": "j-1", "stepName": "etl", "command": "s3://b/x.jar"}}
	httpJob := types.JobConfig{Type: types.TriggerHTTP, Config: map[string]interface{}{"url": "https://example.com/run"}}
	sfnJob := types.JobConfig{Type: types.TriggerStepFunction, Config: map[string]interface{}{"stateMachineArn": "arn:aws:states:us-east-1:1:stateMachine:job"}}
	setup := func(t *testing.T, job types.JobConfig, withRow bool, exec *fakeExecutor) (*lambda.Deps, *storetest.Mem, *recorder) {
		t.Helper()
		d, mem, rec := memDeps(t, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}, Job: job,
			Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}}})
		d.TriggerRunner = exec
		if withRow {
			if ok, err := d.Store.AcquireTriggerLock(context.Background(), "p", "s", ctDate, time.Hour); !ok || err != nil {
				t.Fatalf("AcquireTriggerLock = %v, %v", ok, err)
			}
		}
		return d, mem, rec
	}
	trig := func(d *lambda.Deps) (lambda.OrchestratorOutput, error) {
		return orchestrator.HandleOrchestrator(context.Background(), d, lambda.OrchestratorInput{
			Mode: "trigger", PipelineID: "p", ScheduleID: "s", Date: ctDate, ExecutionName: ctExec,
		})
	}

	t.Run("GlueAmbiguousErrorWritesOutcomeUnknown", func(t *testing.T) {
		d, mem, rec := setup(t, glueJob, true, &fakeExecutor{err: &trigger.JobFailedError{
			Message: "glue trigger: StartJobRun failed: StatusCode: 500", Category: types.FailureOutcomeUnknown}})
		out, err := trig(d)
		if err != nil || out.Mode != "trigger" || out.RunID != ctExec {
			t.Fatalf("trigger = %+v, %v; want a result for run %s and no error", out, err, ctExec)
		}
		rows := jobRows(t, mem)
		if len(rows) != 1 || strAttr(t, rows[0], "event") != types.JobEventFail ||
			strAttr(t, rows[0], "category") != string(types.FailureOutcomeUnknown) || launchMark(t, mem) != ctExec {
			t.Fatalf("job rows for the run = %v, mark %q; want one fail row of category OUTCOME_UNKNOWN, mark kept", rows, launchMark(t, mem))
		}
		assertEndsFinal(t, d, rec, out)
	})

	// The first attempt cannot write its OUTCOME_UNKNOWN row, so it fails the
	// Trigger state; the retry finds the run's own mark and does not launch.
	t.Run("SecondInvocationWithOwnMarkDoesNotSubmit", func(t *testing.T) {
		d, mem, rec := setup(t, glueJob, true, &fakeExecutor{err: &trigger.JobFailedError{Message: "StartJobRun: StatusCode: 500", Category: types.FailureOutcomeUnknown}})
		fake := d.Store.Client.(*storetest.FakeDynamo)
		put := fake.PutItemFn
		fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			if *in.TableName == "joblog" {
				return nil, errors.New("joblog unavailable")
			}
			return put(ctx, in)
		}
		if _, err := trig(d); err == nil || !strings.Contains(err.Error(), "StatusCode: 500") || launchMark(t, mem) != ctExec {
			t.Fatalf("trigger error %v, mark %q; want an error naming the launch error, and the mark kept", err, launchMark(t, mem))
		}
		exec := &fakeExecutor{}
		fake.PutItemFn, d.TriggerRunner = put, exec
		out, err := trig(d)
		if err != nil || exec.got != nil || len(jobRows(t, mem)) != 1 || strAttr(t, jobRows(t, mem)[0], "category") != string(types.FailureOutcomeUnknown) {
			t.Fatalf("retry = %+v, %v, executed %v, rows %v; want a result, no launch, one OUTCOME_UNKNOWN row", out, err, exec.got != nil, jobRows(t, mem))
		}
		assertEndsFinal(t, d, rec, out)
	})

	// The first attempt wrote its OUTCOME_UNKNOWN row and its result was lost;
	// the retry finds the row, writes no second one and returns the run.
	t.Run("RetryAfterOutcomeRowWritesNoSecond", func(t *testing.T) {
		exec := &fakeExecutor{}
		d, mem, rec := setup(t, glueJob, true, exec)
		setLaunchMark(t, d, ctExec)
		if err := d.Store.WriteJobEvent(context.Background(), "p", "s", ctDate, types.JobEventFail, ctExec, 0, "earlier attempt",
			store.WithFailureCategory(types.FailureOutcomeUnknown)); err != nil {
			t.Fatalf("WriteJobEvent: %v", err)
		}
		fake := d.Store.Client.(*storetest.FakeDynamo)
		put, writes := fake.PutItemFn, 0
		fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			if *in.TableName == "joblog" {
				writes++
			}
			return put(ctx, in)
		}
		out, err := trig(d)
		if err != nil || exec.got != nil || writes != 0 || len(jobRows(t, mem)) != 1 ||
			out.Mode != "trigger" || out.RunID != ctExec || out.JobType != string(types.TriggerGlue) {
			t.Fatalf("retry = %+v, %v, executed %v, joblog writes %d; want the run's trigger result, no launch and no write",
				out, err, exec.got != nil, writes)
		}
		assertEndsFinal(t, d, rec, out)
	})

	t.Run("OutcomeRowReadFailureWritesNothing", func(t *testing.T) {
		exec := &fakeExecutor{}
		d, mem, _ := setup(t, glueJob, true, exec)
		setLaunchMark(t, d, ctExec)
		fake := d.Store.Client.(*storetest.FakeDynamo)
		query := fake.QueryFn
		fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
			if *in.TableName == "joblog" {
				return nil, errors.New("joblog unavailable")
			}
			return query(ctx, in)
		}
		if _, err := trig(d); err == nil || !strings.Contains(err.Error(), "joblog unavailable") || exec.got != nil || len(jobRows(t, mem)) != 0 {
			t.Errorf("trigger error %v, executed %v, rows %v; want the read error, no launch and no row", err, exec.got != nil, jobRows(t, mem))
		}
	})

	t.Run("GlueThrottleStillRetries", func(t *testing.T) {
		d, mem, _ := setup(t, glueJob, true, nil)
		var markAtLaunch string
		d.TriggerRunner = &fakeExecutor{err: errors.New("glue trigger: StartJobRun failed: ThrottlingException"),
			hook: func() { markAtLaunch = launchMark(t, mem) }}
		if _, err := trig(d); err == nil {
			t.Fatal("trigger returned no error; want one, so the Trigger state retries")
		}
		if markAtLaunch != ctExec || launchMark(t, mem) != "" {
			t.Errorf("launching mark at launch %q, after %q; want %q, then cleared", markAtLaunch, launchMark(t, mem), ctExec)
		}
		if rows := jobRows(t, mem); len(rows) != 1 || strAttr(t, rows[0], "event") != types.JobEventInfraTriggerFailure {
			t.Errorf("job rows = %v; want only the infra failure row for a rejected launch", rows)
		}
	})

	t.Run("EMRNextRunWithOldMarkSubmits", func(t *testing.T) {
		exec := &fakeExecutor{meta: map[string]interface{}{"emr_cluster_id": "j-1", "emr_step_id": "s-1"}}
		d, mem, _ := setup(t, emrJob, true, exec)
		setLaunchMark(t, d, "p-s-2026-03-01-1709200000")
		out, err := trig(d)
		if err != nil || exec.got == nil || out.RunID != "s-1" || launchMark(t, mem) != ctExec {
			t.Errorf("trigger = %+v, %v, executed %v, mark %q; want the job launched and the mark on %s",
				out, err, exec.got != nil, launchMark(t, mem), ctExec)
		}
	})

	t.Run("IdempotentTypeResubmitsWithMark", func(t *testing.T) {
		exec := &fakeExecutor{meta: map[string]interface{}{"executionArn": "arn:aws:states:us-east-1:1:execution:job:" + ctExec}}
		d, mem, _ := setup(t, sfnJob, true, exec)
		setLaunchMark(t, d, ctExec)
		if out, err := trig(d); err != nil || exec.got == nil || len(jobRows(t, mem)) != 0 {
			t.Errorf("trigger = %+v, %v, executed %v; want the execution started again under its name, no job row", out, err, exec.got != nil)
		}
	})

	// Whatever the job type, a job is not launched until its start is recorded.
	// The Trigger state's next attempt, whose mark succeeds, launches it once.
	for _, tt := range []struct {
		name    string
		job     types.JobConfig
		withRow bool // false: the row is missing at the first attempt; true: its write fails
		wantErr string
	}{
		{name: "GlueMarkFindsNoRow", job: glueJob, wantErr: store.ErrTriggerNotFound.Error()},
		{name: "HTTPMarkFindsNoRow", job: httpJob, wantErr: store.ErrTriggerNotFound.Error()},
		{name: "HTTPMarkWriteFails", job: httpJob, withRow: true, wantErr: "throttled"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			launches := 0
			d, _, _ := setup(t, tt.job, tt.withRow, &fakeExecutor{hook: func() { launches++ }})
			fake := d.Store.Client.(*storetest.FakeDynamo)
			update := fake.UpdateItemFn
			if tt.withRow {
				fake.UpdateItemFn = func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
					return nil, errors.New("throttled")
				}
			}
			if _, err := trig(d); err == nil || !strings.HasPrefix(err.Error(), "trigger mark launch: ") || !strings.Contains(err.Error(), tt.wantErr) || launches != 0 {
				t.Fatalf("first attempt error %v, launches %d; want the mark error with %q and no launch", err, launches, tt.wantErr)
			}

			fake.UpdateItemFn = update
			if !tt.withRow {
				if ok, err := d.Store.AcquireTriggerLock(context.Background(), "p", "s", ctDate, time.Hour); !ok || err != nil {
					t.Fatalf("AcquireTriggerLock = %v, %v", ok, err)
				}
			}
			if _, err := trig(d); err != nil || launches != 1 {
				t.Errorf("second attempt error %v, launches %d; want one launch", err, launches)
			}
		})
	}
}
