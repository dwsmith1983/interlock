package orchestrator_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/lambda/orchestrator"
	"github.com/dwsmith1983/interlock/internal/trigger"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestHandleTrigger_MarksStarted: the trigger row is marked started at the
// clock's time before Execute runs (a lambda job runs inside it), whatever
// Execute returns, with the config's overdue time when it has an SLA.
func TestHandleTrigger_MarksStarted(t *testing.T) {
	httpJob := types.JobConfig{Type: types.TriggerHTTP, Config: map[string]interface{}{"url": "https://example.com/run"}}
	lambdaJob := types.JobConfig{Type: types.TriggerLambda, Config: map[string]interface{}{"functionName": "f"}}
	const started = "2026-03-01T12:00:00Z" // memDeps' clock
	tests := []struct {
		name    string
		job     types.JobConfig
		execErr error
		wantErr bool
		sla     *types.SLAConfig
		overdue int64
	}{
		{name: "http success", job: httpJob},
		{name: "http with sla", job: httpJob, sla: &types.SLAConfig{Deadline: "10:00", ExpectedDuration: "30m", OverdueGrace: "15m"}, overdue: 2700},
		{name: "lambda success", job: lambdaJob},
		{name: "lambda job failure", job: lambdaJob, execErr: &trigger.JobFailedError{Message: "boom"}},
		{name: "infra error still marks the launch", job: httpJob, execErr: errors.New("connection refused"), wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			d, _, _ := memDeps(t, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}, Job: tt.job, SLA: tt.sla,
				Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}}})
			var seen string // startedAt as Execute sees it
			d.TriggerRunner = &fakeExecutor{err: tt.execErr, hook: func() {
				if rec, err := d.Store.GetTrigger(ctx, "p", "s", ctDate); err == nil && rec != nil {
					seen = rec.StartedAt
				}
			}}
			if ok, err := d.Store.AcquireTriggerLock(ctx, "p", "s", ctDate, time.Hour); !ok || err != nil {
				t.Fatalf("AcquireTriggerLock = %v, %v", ok, err)
			}

			out, err := orchestrator.HandleOrchestrator(ctx, d, lambda.OrchestratorInput{
				Mode: "trigger", PipelineID: "p", ScheduleID: "s", Date: ctDate, ExecutionName: ctExec,
			})
			if (err != nil) != tt.wantErr || (!tt.wantErr && (out.Mode != "trigger" || out.RunID != ctExec)) {
				t.Fatalf("HandleOrchestrator = %+v, %v; want an error %v, else the output for run %s", out, err, tt.wantErr, ctExec)
			}

			rec, err := d.Store.GetTrigger(ctx, "p", "s", ctDate)
			if err != nil {
				t.Fatalf("GetTrigger: %v", err)
			}
			if seen != started || rec == nil || rec.StartedAt != started || rec.OverdueAfter != tt.overdue {
				t.Errorf("startedAt at Execute %q, trigger row %+v; want startedAt %q, overdueAfter %d", seen, rec, started, tt.overdue)
			}
		})
	}
}
