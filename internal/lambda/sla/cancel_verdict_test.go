package sla_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/lambda/sla"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// verdictRow is the trigger row of date with status and, unless empty, the
// SLA verdict already recorded for the date.
func verdictRow(date, status, verdict string) map[string]ddbtypes.AttributeValue {
	row := map[string]ddbtypes.AttributeValue{
		"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
		"SK":     &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("stream", date)},
		"status": &ddbtypes.AttributeValueMemberS{Value: status},
	}
	if verdict != "" {
		row["slaVerdict"] = &ddbtypes.AttributeValueMemberS{Value: verdict}
	}
	return row
}

// storedVerdict is the slaVerdict on date's trigger row in mem.
func storedVerdict(mem *storetest.Mem, date string) string {
	v, _ := mem.Get("control", types.PipelinePK("p"), types.TriggerSK("stream", date))["slaVerdict"].(*ddbtypes.AttributeValueMemberS)
	if v == nil {
		return ""
	}
	return v.Value
}

// TestSLACancel_OneVerdictPerDate: a date gets one SLA verdict, from the first
// run that yields one, and cancel records it on the date's trigger row. Only
// SLA_MET is published. A rerun of a date with a verdict publishes nothing but
// still deletes its schedules. A failed SLA_MET write is logged at error level
// and does not fail the step, which would publish SLA_MET again on retry. A
// failed SLA_BREACH write, with nothing published, is returned.
func TestSLACancel_OneVerdictPerDate(t *testing.T) {
	t.Setenv("SKIP_SCHEDULER", "")
	const day = "2026-03-10"
	met, breach := string(types.EventSLAMet), string(types.EventSLABreach)
	completed, failed := types.TriggerStatusCompleted, types.TriggerStatusFailedFinal
	type in = lambda.SLAMonitorInput
	before := in{Date: day, WarningAt: day + "T11:45:00Z", BreachAt: day + "T11:59:00Z"}
	past := in{Date: day, BreachAt: day + "T10:00:00Z"}
	relative := in{Date: day, MaxDuration: "2h", SensorArrivalAt: day + "T08:00:00Z"}
	hourly := in{Date: day + "T07", BreachAt: day + "T08:30:00Z"}

	tests := []struct {
		name        string
		in          in
		status      string
		verdict     string // the verdict on the row before cancel
		ebErr       error
		writeErr    error
		wantTypes   []string
		wantVerdict string
		wantErr     string
		wantLog     string // the one ERROR line logged; "" means none
	}{
		{name: "met, rerun past the breach", in: past, status: completed, verdict: met, wantVerdict: met},
		{name: "breach, rerun past the breach", in: past, status: completed, verdict: breach, wantVerdict: breach},
		{name: "met, rerun before the breach", in: before, status: completed, verdict: met, wantVerdict: met},
		{name: "verdict, failed rerun", in: past, status: failed, verdict: breach, wantVerdict: breach},
		{name: "verdict, relative SLA", in: relative, status: completed, verdict: met, wantVerdict: met},
		{name: "verdict, hourly date", in: hourly, status: completed, verdict: met, wantVerdict: met},
		{name: "no verdict, met", in: before, status: completed, wantTypes: []string{met}, wantVerdict: met},
		{name: "no verdict, breach", in: past, status: completed, wantVerdict: breach},
		{name: "no verdict, failed before the breach", in: before, status: failed},
		{
			name: "publish error records nothing", in: before, status: completed, ebErr: errors.New("EventBridge unavailable"),
			wantErr: "publish SLA cancel verdict",
		},
		{
			name: "verdict write error still publishes", in: before, status: completed, writeErr: errors.New("throttled"),
			wantTypes: []string{met}, wantLog: `level=ERROR msg="recording the SLA_MET verdict failed, a rerun may publish another"`,
		},
		{
			name: "verdict write error, breach", in: past, status: completed, writeErr: errors.New("throttled"),
			wantErr: "record SLA_BREACH verdict: ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			mem.Put("control", verdictRow(tt.in.Date, tt.status, tt.verdict))
			if tt.writeErr != nil {
				fake.UpdateItemFn = func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
					return nil, tt.writeErr
				}
			}
			d := testDeps(fake, time.Date(2026, 3, 10, 11, 0, 0, 0, time.UTC))
			var logs bytes.Buffer
			d.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			sched := &deletingScheduler{}
			eb := &countingEventBridge{err: tt.ebErr}
			d.Scheduler, d.EventBridge, d.EventBusName = sched, eb, "test-bus"
			input := tt.in
			input.Mode, input.PipelineID, input.ScheduleID = "cancel", "p", "stream"

			_, err := sla.HandleSLAMonitor(context.Background(), d, input)

			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Errorf("error = %v, want it to contain %q", err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatalf("HandleSLAMonitor returned error: %v", err)
			}
			if len(sched.deleted) != 2 {
				t.Errorf("deleted schedules = %v, want warning and breach", sched.deleted)
			}
			if !slices.Equal(eb.detailTypes, tt.wantTypes) {
				t.Errorf("published %v, want %v", eb.detailTypes, tt.wantTypes)
			}
			if got := storedVerdict(mem, tt.in.Date); got != tt.wantVerdict {
				t.Errorf("slaVerdict = %q, want %q", got, tt.wantVerdict)
			}
			if n := strings.Count(logs.String(), "level=ERROR"); n != min(len(tt.wantLog), 1) || !strings.Contains(logs.String(), tt.wantLog) {
				t.Errorf("logs = %q, want one ERROR line %q (none when empty)", logs.String(), tt.wantLog)
			}
		})
	}
}

// TestSLACancel_JudgedByRunStatus: the state machine passes how its own run
// ended, and cancel judges SLA_MET by that, since a rerun accepted between the
// run's completion and its cancel step has already set the row RUNNING. A date
// with no row or with a verdict is still skipped, and a failed row read is
// returned with nothing published or recorded. SLA_BREACH is recorded and not published. Without a status the
// row's decides.
func TestSLACancel_JudgedByRunStatus(t *testing.T) {
	t.Setenv("SKIP_SCHEDULER", "")
	const day = "2026-03-10"
	met, breach := string(types.EventSLAMet), string(types.EventSLABreach)
	completed, failed, running := types.TriggerStatusCompleted, types.TriggerStatusFailedFinal, types.TriggerStatusRunning
	beforeBreach, pastBreach := day+"T11:59:00Z", day+"T10:00:00Z"

	tests := []struct {
		name        string
		breachAt    string
		row         string // the row's status; "" means no row
		verdict     string // the verdict on the row before cancel
		status      string // the status the state machine passes
		readErr     bool   // the trigger row read fails
		wantTypes   []string
		wantStatus  string // detail.status of the published event
		wantVerdict string
	}{
		{name: "running row, run completed before the breach", breachAt: beforeBreach, row: running, status: completed,
			wantTypes: []string{met}, wantStatus: completed, wantVerdict: met},
		{name: "running row, run failed before the breach", breachAt: beforeBreach, row: running, status: failed},
		{name: "completed row, run failed before the breach", breachAt: beforeBreach, row: completed, status: failed},
		{name: "running row, run failed past the breach", breachAt: pastBreach, row: running, status: failed, wantVerdict: breach},
		{name: "date with a verdict, run completed", breachAt: beforeBreach, row: running, verdict: breach, status: completed, wantVerdict: breach},
		{name: "no row, run completed", breachAt: beforeBreach, status: completed},
		{name: "read error, run completed before the breach", breachAt: beforeBreach, row: running, status: completed, readErr: true},
		{name: "read error, run failed past the breach", breachAt: pastBreach, row: running, status: failed, readErr: true},
		{name: "no status, running row before the breach", breachAt: beforeBreach, row: running},
		{name: "no status, completed row before the breach", breachAt: beforeBreach, row: completed,
			wantTypes: []string{met}, wantStatus: completed, wantVerdict: met},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			if tt.row != "" {
				mem.Put("control", verdictRow(day, tt.row, tt.verdict))
			}
			if tt.readErr {
				fake.GetItemFn = func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
					return nil, errors.New("throttled")
				}
			}
			d := testDeps(fake, time.Date(2026, 3, 10, 11, 0, 0, 0, time.UTC))
			eb := &countingEventBridge{}
			d.Scheduler, d.EventBridge, d.EventBusName = &deletingScheduler{}, eb, "test-bus"
			input := lambda.SLAMonitorInput{Mode: "cancel", PipelineID: "p", ScheduleID: "stream", Date: day, BreachAt: tt.breachAt, Status: tt.status}

			_, err := sla.HandleSLAMonitor(context.Background(), d, input)

			if tt.readErr {
				if err == nil || !strings.Contains(err.Error(), "cancel trigger lookup: ") {
					t.Fatalf("error = %v, want a trigger lookup error", err)
				}
			} else if err != nil {
				t.Fatalf("HandleSLAMonitor returned error: %v", err)
			}
			if !slices.Equal(eb.detailTypes, tt.wantTypes) {
				t.Errorf("published %v, want %v", eb.detailTypes, tt.wantTypes)
			}
			if len(eb.details) == 1 && eb.details[0].Detail["status"] != tt.wantStatus {
				t.Errorf("detail.status = %v, want %q", eb.details[0].Detail["status"], tt.wantStatus)
			}
			if got := storedVerdict(mem, day); got != tt.wantVerdict {
				t.Errorf("slaVerdict = %q, want %q", got, tt.wantVerdict)
			}
			if tt.row == "" && mem.Get("control", types.PipelinePK("p"), types.TriggerSK("stream", day)) != nil {
				t.Error("cancel created a trigger row")
			}
		})
	}
}

// TestSLACancel_RerunAcrossTheBreach: a run that meets the SLA and a rerun
// that ends after the breach, on one store, publish SLA_MET only.
func TestSLACancel_RerunAcrossTheBreach(t *testing.T) {
	t.Setenv("SKIP_SCHEDULER", "")
	fake, mem := storetest.NewMem()
	mem.Put("control", verdictRow("2026-03-10", types.TriggerStatusCompleted, ""))
	now := time.Date(2026, 3, 10, 11, 0, 0, 0, time.UTC)
	d := testDeps(fake, now)
	d.NowFunc = func() time.Time { return now }
	eb := &countingEventBridge{}
	d.EventBridge, d.EventBusName = eb, "test-bus"
	input := lambda.SLAMonitorInput{Mode: "cancel", PipelineID: "p", ScheduleID: "stream", Date: "2026-03-10", BreachAt: "2026-03-10T11:59:00Z"}

	for _, at := range []time.Time{now, now.Add(90 * time.Minute)} {
		now = at
		if _, err := sla.HandleSLAMonitor(context.Background(), d, input); err != nil {
			t.Fatalf("HandleSLAMonitor at %s: %v", at.Format(time.Kitchen), err)
		}
	}

	if want := []string{string(types.EventSLAMet)}; !slices.Equal(eb.detailTypes, want) {
		t.Errorf("published %v, want %v", eb.detailTypes, want)
	}
}
