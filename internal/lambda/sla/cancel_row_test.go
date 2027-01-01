package sla_test

import (
	"bytes"
	"context"
	"encoding/json"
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

// TestSLACancel_RunRow: a run whose RUN# row the schedule wrote is judged
// against the row's SLA times, whatever the input's deadline, the config's
// deadlineDayOffset or the deadline's cadence say. A row with no SLA times, or
// with a warning and no breach, gets no verdict, and the WARN about the input's
// deadline is logged only for a deadline that fits the date. No row, a row
// written by hand or a row that does not read is judged from the input and the
// config, as is a relative SLA. A failed row read is returned after both
// schedules are deleted. The verdict is recorded on the trigger row, and only
// SLA_MET is published.
func TestSLACancel_RunRow(t *testing.T) {
	const (
		day      = "2026-03-10"
		fromRow  = "0123456789abcdef"
		inputLog = `msg="the run has no RUN# row the schedule wrote, judging the SLA from the input" pipeline=p date=2026-03-10`
		badLog   = `level=WARN msg="run row does not read in cancel, judging the SLA from the input" pipeline=p date=2026-03-10`
		noSLALog = `level=WARN msg="no SLA deadline could be determined, skipping verdict" pipeline=p date=2026-03-10`
		mismatch = `level=WARN msg="run row has no SLA times, ignoring the input's deadline" pipeline=p date=2026-03-10`
		noBreach = `level=WARN msg="RUN# row has an SLA warning and no breach, no SLA verdict" pipeline=p date=2026-03-10`
	)
	// watched are the lines a case must log only when its wantLog names them.
	watched := []string{inputLog, mismatch, noBreach}
	met, breach := string(types.EventSLAMet), string(types.EventSLABreach)
	type in = lambda.SLAMonitorInput
	// row is a RUN# row the schedule wrote with the given SLA times.
	row := func(warningAt, breachAt string) []string {
		attrs := []string{"scheduledFrom", fromRow}
		if warningAt != "" {
			attrs = append(attrs, "slaWarningAt", day+"T"+warningAt+":00Z")
		}
		if breachAt != "" {
			attrs = append(attrs, "slaBreachAt", day+"T"+breachAt+":00Z")
		}
		return attrs
	}
	tests := []struct {
		name       string
		in         in
		offset     int      // the config's deadlineDayOffset
		run        []string // the RUN# row's attributes; nil means no row
		failRun    bool     // the RUN# read fails
		wantType   string   // the verdict recorded, "" for none
		wantWarn   string
		wantBreach string
		wantLog    []string
		wantErr    string
	}{
		{name: "row breach before the input's", in: in{Deadline: "12:00"}, run: row("10:00", "10:30"),
			wantType: breach, wantWarn: day + "T10:00:00Z", wantBreach: day + "T10:30:00Z"},
		{name: "row breach after the input's", in: in{Deadline: "10:00"}, run: row("11:30", "12:00"),
			wantType: met, wantWarn: day + "T11:30:00Z", wantBreach: day + "T12:00:00Z"},
		{name: "deadlineDayOffset changed since the row", in: in{Deadline: "10:00"}, offset: 1, run: row("09:30", "10:00"),
			wantType: breach, wantWarn: day + "T09:30:00Z", wantBreach: day + "T10:00:00Z"},
		{name: "input with no deadline, as a hand invoke sends", run: row("09:30", "10:00"),
			wantType: breach, wantWarn: day + "T09:30:00Z", wantBreach: day + "T10:00:00Z"},
		{name: "hourly deadline in the input", in: in{Deadline: ":30"}, run: row("09:30", "10:00"),
			wantType: breach, wantWarn: day + "T09:30:00Z", wantBreach: day + "T10:00:00Z"},
		{name: "row with no SLA times", in: in{Deadline: "10:00"}, run: row("", ""), wantLog: []string{mismatch + " deadline=10:00", noSLALog}},
		{name: "row with no SLA times, deadline of the other cadence", in: in{Deadline: ":30"}, run: row("", ""), wantLog: []string{noSLALog}},
		{name: "row with a warning and no breach", in: in{Deadline: "10:00"}, run: row("09:30", ""),
			wantLog: []string{noBreach + " warningAt=2026-03-10T09:30:00Z", noSLALog}},
		{name: "no row", in: in{Deadline: "10:00"}, offset: 1,
			wantType: met, wantWarn: "2026-03-11T09:30:00Z", wantBreach: "2026-03-11T10:00:00Z", wantLog: []string{"level=INFO " + inputLog + " handRow=false"}},
		{name: "row written by hand", in: in{Deadline: "12:00"}, run: []string{"slaBreachAt", day + "T10:00:00Z"},
			wantType: met, wantWarn: day + "T11:30:00Z", wantBreach: day + "T12:00:00Z", wantLog: []string{"level=INFO " + inputLog + " handRow=true"}},
		{name: "row that does not read", in: in{Deadline: "12:00"}, run: []string{"scheduledFrom", fromRow, "slaBreachAt", "ten"},
			wantType: met, wantWarn: day + "T11:30:00Z", wantBreach: day + "T12:00:00Z", wantLog: []string{badLog}},
		{name: "row read fails", in: in{Deadline: "12:00"}, run: row("09:30", "10:00"), failRun: true,
			wantErr: `cancel run lookup for p: get run row "2026-03-10" for "p": get failed`},
		{name: "relative SLA beside a row", in: in{MaxDuration: "2h", SensorArrivalAt: day + "T08:00:00Z"}, run: row("11:30", "12:00"),
			wantType: breach, wantWarn: day + "T09:30:00Z", wantBreach: day + "T10:00:00Z"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			cfg := types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}}
			if tt.in.Deadline != "" {
				cfg.SLA = &types.SLAConfig{Deadline: tt.in.Deadline, DeadlineDayOffset: tt.offset, ExpectedDuration: "30m"}
			}
			mem.Put("control", configItem(t, cfg))
			mem.Put("control", triggerItem(types.TriggerStatusCompleted))
			if tt.run != nil {
				putRun(mem, day, tt.run...)
			}
			get := fake.GetItemFn
			fake.GetItemFn = func(ctx context.Context, req *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				if tt.failRun && req.Key["SK"].(*ddbtypes.AttributeValueMemberS).Value == types.RunSK(day) {
					return nil, errors.New("get failed")
				}
				return get(ctx, req)
			}
			d, logs := testDeps(fake, time.Date(2026, 3, 10, 11, 0, 0, 0, time.UTC)), &bytes.Buffer{}
			d.Logger = slog.New(slog.NewTextHandler(logs, nil))
			sched, eb := &deletingScheduler{}, &countingEventBridge{}
			d.Scheduler, d.EventBridge, d.EventBusName = sched, eb, "test-bus"
			t.Setenv("SKIP_SCHEDULER", "")
			input := tt.in
			input.Mode, input.PipelineID, input.ScheduleID, input.Date = "cancel", "p", "stream", day
			if input.Deadline != "" {
				input.ExpectedDuration = "30m"
			}

			out, err := sla.HandleSLAMonitor(context.Background(), d, input)

			if want := []string{lambda.SLAScheduleName("p", "stream", day, "warning"), lambda.SLAScheduleName("p", "stream", day, "breach")}; !slices.Equal(sched.deleted, want) {
				t.Errorf("deleted schedules = %v, want %v", sched.deleted, want)
			}
			for _, want := range tt.wantLog {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("logs = %s, want a line with %s", logs, want)
				}
			}
			for _, line := range watched {
				named := slices.ContainsFunc(tt.wantLog, func(want string) bool { return strings.Contains(want, line) })
				if !named && strings.Contains(logs.String(), line) {
					t.Errorf("logs = %s, want no line with %s", logs, line)
				}
			}
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr || eb.calls != 0 {
					t.Fatalf("cancel = %+v, %v with %d publishes, want error %q and none", out, err, eb.calls, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("HandleSLAMonitor returned error: %v", err)
			}
			if out.WarningAt != tt.wantWarn || out.BreachAt != tt.wantBreach || (tt.wantType != "" && out.AlertType != tt.wantType) {
				t.Errorf("output = %+v, want %s at %s, %s", out, tt.wantType, tt.wantWarn, tt.wantBreach)
			}
			if got := storedVerdict(mem, day); got != tt.wantType {
				t.Errorf("recorded verdict = %q, want %q", got, tt.wantType)
			}
			if tt.wantType != met {
				if eb.calls != 0 {
					t.Errorf("published %v, want nothing", eb.detailTypes)
				}
				return
			}
			if !slices.Equal(eb.detailTypes, []string{met}) {
				t.Fatalf("published %v, want %s", eb.detailTypes, met)
			}
			if detail := eb.details[0].Detail; detail["breachAt"] != tt.wantBreach || detail["deadline"] != cmpOrNil(tt.in.Deadline) {
				t.Errorf("detail = %v, want breachAt %s and deadline %q", detail, tt.wantBreach, tt.in.Deadline)
			}
		})
	}
}

// TestSLACancel_InputWithoutSLA: the state machine sends every execution to
// cancel, and one whose input has an empty sla block (sla removed from the
// config, or never set) is judged by the run's RUN# row before any schedule is
// deleted. A row the schedule wrote with SLA times gets both schedules deleted
// and its verdict recorded, published only for SLA_MET. No row, a row written
// by hand or one with no SLA times returns quietly: no Scheduler call, no
// publish, no WARN, only a DEBUG line, as the watchdog made no schedules for
// it. A row that does not read gets both
// schedules deleted and a WARN, and a row with a warning and no breach a WARN,
// neither a verdict. A failed read is returned with no schedule deleted. None
// logs the WARN that no SLA deadline was found.
func TestSLACancel_InputWithoutSLA(t *testing.T) {
	const (
		day      = "2026-03-10"
		quietLog = `level=DEBUG msg="no SLA in the input or on the run's RUN# row, nothing to cancel" pipeline=p date=2026-03-10`
		badLog   = `level=WARN msg="run row does not read in cancel and the input has no SLA, no SLA verdict" pipeline=p date=2026-03-10`
		noBreach = `level=WARN msg="RUN# row has an SLA warning and no breach, no SLA verdict" pipeline=p date=2026-03-10`
		noSLALog = `no SLA deadline could be determined`
	)
	met, breach := string(types.EventSLAMet), string(types.EventSLABreach)
	scheduled := func(attrs ...string) []string { return append([]string{"scheduledFrom", "0123456789abcdef"}, attrs...) }
	tests := []struct {
		name       string
		run        []string // the RUN# row's attributes; nil means no row
		failRun    bool
		wantType   string // the verdict recorded, "" for none
		wantDelete bool   // both schedules are deleted
		wantBreach string
		wantWarn   string // "" means no WARN
		wantErr    string
	}{
		{name: "row breach ahead", run: scheduled("slaWarningAt", day+"T11:30:00Z", "slaBreachAt", day+"T12:00:00Z"),
			wantType: met, wantDelete: true, wantBreach: day + "T12:00:00Z"},
		{name: "row breach passed", run: scheduled("slaWarningAt", day+"T09:30:00Z", "slaBreachAt", day+"T10:00:00Z"),
			wantType: breach, wantDelete: true, wantBreach: day + "T10:00:00Z"},
		{name: "row with no SLA times", run: scheduled()},
		{name: "no row"},
		{name: "row written by hand", run: []string{"slaBreachAt", day + "T10:00:00Z"}},
		{name: "row that does not read", run: scheduled("slaBreachAt", "ten"), wantDelete: true, wantWarn: badLog},
		{name: "row with a warning and no breach", run: scheduled("slaWarningAt", day+"T09:30:00Z"), wantWarn: noBreach},
		{name: "row read fails", run: scheduled("slaBreachAt", day+"T10:00:00Z"), failRun: true,
			wantErr: `cancel run lookup for p: get run row "2026-03-10" for "p": get failed`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			mem.Put("control", configItem(t, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}}))
			mem.Put("control", triggerItem(types.TriggerStatusCompleted))
			if tt.run != nil {
				putRun(mem, day, tt.run...)
			}
			get := fake.GetItemFn
			fake.GetItemFn = func(ctx context.Context, req *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				if tt.failRun && req.Key["SK"].(*ddbtypes.AttributeValueMemberS).Value == types.RunSK(day) {
					return nil, errors.New("get failed")
				}
				return get(ctx, req)
			}
			d, logs := testDeps(fake, time.Date(2026, 3, 10, 11, 0, 0, 0, time.UTC)), &bytes.Buffer{}
			d.Logger = slog.New(slog.NewTextHandler(logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			sched, eb := &deletingScheduler{}, &countingEventBridge{}
			d.Scheduler, d.EventBridge, d.EventBusName = sched, eb, "test-bus"
			t.Setenv("SKIP_SCHEDULER", "")

			// The parameters CancelSLASchedules passes for a config without sla.
			var input lambda.SLAMonitorInput
			if err := json.Unmarshal([]byte(`{"mode":"cancel","pipelineId":"p","scheduleId":"stream","date":"`+day+
				`","deadline":"","expectedDuration":"","maxDuration":"","timezone":"","sensorArrivalAt":"","status":"COMPLETED"}`), &input); err != nil {
				t.Fatal(err)
			}

			out, err := sla.HandleSLAMonitor(context.Background(), d, input)

			var wantDeleted []string
			if tt.wantDelete {
				wantDeleted = []string{lambda.SLAScheduleName("p", "stream", day, "warning"), lambda.SLAScheduleName("p", "stream", day, "breach")}
			}
			if !slices.Equal(sched.deleted, wantDeleted) {
				t.Errorf("deleted schedules = %v, want %v", sched.deleted, wantDeleted)
			}
			wantWarns, quiet := 0, tt.wantType == "" && tt.wantErr == "" && tt.wantWarn == ""
			if tt.wantWarn != "" {
				wantWarns = 1
			}
			if strings.Count(logs.String(), "level=WARN") != wantWarns || !strings.Contains(logs.String(), tt.wantWarn) ||
				strings.Contains(logs.String(), noSLALog) || quiet != strings.Contains(logs.String(), quietLog) {
				t.Errorf("logs = %s, want WARN %q only and the DEBUG line %v", logs, tt.wantWarn, quiet)
			}
			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("cancel = %+v, %v, want error %q", out, err, tt.wantErr)
				}
			} else if err != nil {
				t.Fatalf("HandleSLAMonitor returned error: %v", err)
			}
			if got := storedVerdict(mem, day); got != tt.wantType {
				t.Errorf("recorded verdict = %q, want %q", got, tt.wantType)
			}
			if tt.wantType == "" {
				if eb.calls != 0 || out != (lambda.SLAMonitorOutput{}) {
					t.Errorf("published %v with output %+v, want nothing", eb.detailTypes, out)
				}
				return
			}
			if out.AlertType != tt.wantType || out.BreachAt != tt.wantBreach {
				t.Fatalf("output %+v, want %s with %s", out, tt.wantType, tt.wantBreach)
			}
			if tt.wantType != met {
				if eb.calls != 0 {
					t.Errorf("published %v, want nothing", eb.detailTypes)
				}
				return
			}
			if !slices.Equal(eb.detailTypes, []string{met}) {
				t.Fatalf("published %v, want %s", eb.detailTypes, met)
			}
			if detail := eb.details[0].Detail; detail["breachAt"] != tt.wantBreach || detail["deadline"] != nil || detail["status"] != types.TriggerStatusCompleted {
				t.Errorf("detail = %v, want breachAt %s, status COMPLETED and no deadline", detail, tt.wantBreach)
			}
		})
	}
}

// cmpOrNil is s as a detail value: nil when empty, since addDeadline then
// leaves the key out.
func cmpOrNil(s string) any {
	if s == "" {
		return nil
	}
	return s
}
