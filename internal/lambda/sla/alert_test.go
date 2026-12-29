package sla_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"log/slog"
	"reflect"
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

// putRun writes pipeline p's RUN# row for key, with extra string attributes
// as name, value pairs.
func putRun(mem *storetest.Mem, key string, attrs ...string) {
	row := map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
		"SK": &ddbtypes.AttributeValueMemberS{Value: types.RunSK(key)},
	}
	for i := 0; i+1 < len(attrs); i += 2 {
		row[attrs[i]] = &ddbtypes.AttributeValueMemberS{Value: attrs[i+1]}
	}
	mem.Put("control", row)
}

// TestSLAFireAlert_RetryKeepsAlerts pins that a retry does not silence the
// SLA: while the trigger row is RUNNING the warning and breach publish,
// whatever the newest job row is (a retry's is the previous attempt's fail). A
// finished trigger row suppresses them, as does a finished job row when there
// is no trigger row, and a warning due at or after the breach time is dropped.
func TestSLAFireAlert_RetryKeepsAlerts(t *testing.T) {
	const date = "2026-03-10"
	now := time.Date(2026, 3, 11, 9, 30, 0, 0, time.UTC)
	tests := []struct {
		name        string
		trigger     string // "" means no trigger row
		jobRow      string // "" means no job rows
		alertType   string
		breachAt    string // "" means 2026-03-11T10:00:00Z
		wantPublish int
	}{
		{name: "RetryRunningWarning", trigger: types.TriggerStatusRunning, jobRow: types.JobEventFail, alertType: "SLA_WARNING", wantPublish: 1},
		{name: "RetryRunningBreach", trigger: types.TriggerStatusRunning, jobRow: types.JobEventFail, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "RetryAfterTimeoutBreach", trigger: types.TriggerStatusRunning, jobRow: types.JobEventTimeout, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "RunningSuccessPublishes", trigger: types.TriggerStatusRunning, jobRow: types.JobEventSuccess, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "RunningValidationExhaustedPublishes", trigger: types.TriggerStatusRunning, jobRow: types.JobEventValidationExhausted, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "CompletedSuppresses", trigger: types.TriggerStatusCompleted, jobRow: types.JobEventSuccess, alertType: "SLA_BREACH", wantPublish: 0},
		{name: "FailedFinalSuppresses", trigger: types.TriggerStatusFailedFinal, jobRow: types.JobEventFail, alertType: "SLA_BREACH", wantPublish: 0},
		{name: "NoTriggerTerminalRowSuppresses", jobRow: types.JobEventInfraTriggerExhausted, alertType: "SLA_BREACH", wantPublish: 0},
		{name: "NotStartedPublishes", alertType: "SLA_BREACH", wantPublish: 1},
		{name: "ReleasedEvaluationPublishes", jobRow: types.JobEventEvaluationReleased, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "WarningAtBreachSuppressed", alertType: "SLA_WARNING", breachAt: "2026-03-11T09:30:00Z", wantPublish: 0},
		{name: "WarningPastBreachSuppressed", alertType: "SLA_WARNING", breachAt: "2026-03-11T09:00:00Z", wantPublish: 0},
		{name: "BreachPastBreachPublishes", alertType: "SLA_BREACH", breachAt: "2026-03-11T09:00:00Z", wantPublish: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			putRun(mem, date)
			if tt.trigger != "" {
				mem.Put("control", map[string]ddbtypes.AttributeValue{
					"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
					"SK":     &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("stream", date)},
					"status": &ddbtypes.AttributeValueMemberS{Value: tt.trigger},
				})
			}
			if tt.jobRow != "" {
				mem.Put("joblog", map[string]ddbtypes.AttributeValue{
					"PK":    &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
					"SK":    &ddbtypes.AttributeValueMemberS{Value: types.JobSK("stream", date, "1773133200000")},
					"event": &ddbtypes.AttributeValueMemberS{Value: tt.jobRow},
				})
			}
			d := testDeps(fake, now)
			eb := &countingEventBridge{}
			d.EventBridge, d.EventBusName = eb, "bus"
			breachAt := tt.breachAt
			if breachAt == "" {
				breachAt = "2026-03-11T10:00:00Z"
			}

			out, err := sla.HandleSLAMonitor(context.Background(), d, lambda.SLAMonitorInput{
				Mode: "fire-alert", PipelineID: "p", ScheduleID: "stream", Date: date,
				AlertType: tt.alertType, BreachAt: breachAt,
			})

			if err != nil {
				t.Fatalf("fire-alert: %v", err)
			}
			if out.AlertType != tt.alertType {
				t.Errorf("AlertType = %q, want %q", out.AlertType, tt.alertType)
			}
			if out.FiredAt != "2026-03-11T09:30:00Z" {
				t.Errorf("FiredAt = %q, want 2026-03-11T09:30:00Z", out.FiredAt)
			}
			if eb.calls != tt.wantPublish {
				t.Fatalf("published %d events, want %d", eb.calls, tt.wantPublish)
			}
		})
	}
}

// TestSLAFireAlert_Publish pins what fire-alert sends for each alert type on
// a run with no trigger or job rows, and how it fails.
func TestSLAFireAlert_Publish(t *testing.T) {
	now := time.Date(2026, 3, 11, 9, 30, 0, 0, time.UTC)
	tests := []struct {
		name      string
		alertType string
		breachAt  string
		noEB      bool
		ebErr     error
		wantErr   string
		wantTypes []string
	}{
		{name: "warning without breach time", alertType: "SLA_WARNING", wantTypes: []string{"SLA_WARNING"}},
		{name: "breach", alertType: "SLA_BREACH", wantTypes: []string{"SLA_BREACH"}},
		{name: "relative warning", alertType: "RELATIVE_SLA_WARNING", breachAt: "2099-01-01T00:00:00Z", wantTypes: []string{"RELATIVE_SLA_WARNING"}},
		{name: "relative breach", alertType: "RELATIVE_SLA_BREACH", wantTypes: []string{"RELATIVE_SLA_BREACH"}},
		{name: "no EventBridge", alertType: "SLA_BREACH", noEB: true},
		{
			name: "publish error", alertType: "SLA_BREACH", ebErr: errors.New("EventBridge unavailable"),
			wantErr: "publish SLA event: publish SLA_BREACH event: EventBridge unavailable",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			putRun(mem, "2026-03-10")
			d := testDeps(fake, now)
			eb := &countingEventBridge{err: tt.ebErr}
			if !tt.noEB {
				d.EventBridge, d.EventBusName = eb, "bus"
			}

			out, err := sla.HandleSLAMonitor(context.Background(), d, lambda.SLAMonitorInput{
				Mode: "fire-alert", PipelineID: "p", ScheduleID: "stream", Date: "2026-03-10",
				AlertType: tt.alertType, BreachAt: tt.breachAt,
			})

			if tt.wantErr != "" {
				if err == nil || err.Error() != tt.wantErr {
					t.Fatalf("error = %v, want %q", err, tt.wantErr)
				}
				if out != (lambda.SLAMonitorOutput{}) {
					t.Errorf("output = %+v, want zero", out)
				}
				return
			}
			if err != nil {
				t.Fatalf("fire-alert: %v", err)
			}
			want := lambda.SLAMonitorOutput{AlertType: tt.alertType, FiredAt: "2026-03-11T09:30:00Z"}
			if out != want {
				t.Errorf("output = %+v, want %+v", out, want)
			}
			if !slices.Equal(eb.detailTypes, tt.wantTypes) {
				t.Errorf("published %v, want %v", eb.detailTypes, tt.wantTypes)
			}
		})
	}
}

// TestSLAFireAlert_EventDetail pins the event fire-alert publishes: its
// envelope and the whole detail map alert consumers read.
func TestSLAFireAlert_EventDetail(t *testing.T) {
	const (
		date        = "2026-03-10"
		b           = "2026-03-11T10:00:00Z"
		running     = types.TriggerStatusRunning
		checkSensor = "pipeline not started \u2014 check sensor data"
		investigate = "pipeline not started \u2014 investigate trigger"
		mayComplete = "pipeline running \u2014 may complete before breach"
	)
	now := time.Date(2026, 3, 11, 9, 30, 0, 0, time.UTC)
	tests := []struct {
		name       string
		trigger    string // "" means no trigger row
		alertType  string
		breachAt   string
		deadline   string
		timezone   string
		wantDetail map[string]interface{}
	}{
		{name: "not started warning", alertType: "SLA_WARNING", breachAt: b, wantDetail: map[string]interface{}{"status": "not started", "source": "schedule", "actionHint": checkSensor, "breachAt": b}},
		{name: "running warning", trigger: running, alertType: "SLA_WARNING", breachAt: b, wantDetail: map[string]interface{}{"status": running, "source": "schedule", "actionHint": mayComplete, "breachAt": b}},
		{name: "running breach", trigger: running, alertType: "SLA_BREACH", wantDetail: map[string]interface{}{"status": running, "source": "schedule", "actionHint": mayComplete}},
		{name: "not started breach", alertType: "SLA_BREACH", wantDetail: map[string]interface{}{"status": "not started", "source": "schedule", "actionHint": investigate}},
		{name: "not started breach with deadline", alertType: "SLA_BREACH", deadline: "14:00", wantDetail: map[string]interface{}{"status": "not started", "source": "schedule", "actionHint": investigate, "deadline": "14:00", "timezone": "UTC"}},
		{name: "breach with deadline, zone and breach time", alertType: "SLA_BREACH", breachAt: b, deadline: "06:00", timezone: "America/New_York", wantDetail: map[string]interface{}{"status": "not started", "source": "schedule", "actionHint": investigate, "deadline": "06:00", "timezone": "America/New_York", "breachAt": b}},
		{name: "breach past its breach time", trigger: running, alertType: "SLA_BREACH", breachAt: "2026-03-11T09:30:00Z", deadline: "09:30", wantDetail: map[string]interface{}{"status": running, "source": "schedule", "actionHint": mayComplete, "deadline": "09:30", "timezone": "UTC", "breachAt": "2026-03-11T09:30:00Z"}},
		{name: "warning with an hourly deadline", alertType: "SLA_WARNING", breachAt: b, deadline: ":00", timezone: "Asia/Tokyo", wantDetail: map[string]interface{}{"status": "not started", "source": "schedule", "actionHint": checkSensor, "deadline": ":00", "timezone": "Asia/Tokyo", "breachAt": b}},
		{name: "no deadline, so no zone", alertType: "SLA_BREACH", breachAt: b, timezone: "Asia/Tokyo", wantDetail: map[string]interface{}{"status": "not started", "source": "schedule", "actionHint": investigate, "breachAt": b}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			putRun(mem, date)
			if tt.trigger != "" {
				mem.Put("control", map[string]ddbtypes.AttributeValue{
					"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
					"SK":     &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("stream", date)},
					"status": &ddbtypes.AttributeValueMemberS{Value: tt.trigger},
				})
			}
			d := testDeps(fake, now)
			eb := &countingEventBridge{}
			d.EventBridge, d.EventBusName = eb, "bus"

			_, err := sla.HandleSLAMonitor(context.Background(), d, lambda.SLAMonitorInput{
				Mode: "fire-alert", PipelineID: "p", ScheduleID: "stream", Date: date,
				AlertType: tt.alertType, BreachAt: tt.breachAt, Deadline: tt.deadline, Timezone: tt.timezone,
			})
			if err != nil {
				t.Fatalf("fire-alert: %v", err)
			}
			if len(eb.details) != 1 {
				t.Fatalf("published %d events, want 1", len(eb.details))
			}
			evt := eb.details[0]
			if evt.PipelineID != "p" || evt.ScheduleID != "stream" || evt.Date != date {
				t.Errorf("event key = %s/%s/%s, want p/stream/%s", evt.PipelineID, evt.ScheduleID, evt.Date, date)
			}
			if want := "pipeline p: " + tt.alertType; evt.Message != want {
				t.Errorf("Message = %q, want %q", evt.Message, want)
			}
			if !evt.Timestamp.Equal(now) {
				t.Errorf("Timestamp = %v, want %v", evt.Timestamp, now)
			}
			if !reflect.DeepEqual(evt.Detail, tt.wantDetail) {
				t.Errorf("Detail = %v, want %v", evt.Detail, tt.wantDetail)
			}
		})
	}
}

// TestSLAFireAlert_ExcludedRunDate: an SLA alert for a run date the calendar
// excludes publishes nothing, so a schedule made before the date was added to
// the calendar stays quiet. A config that cannot be read, or is missing,
// still alerts, as does a shared calendar that does not resolve.
func TestSLAFireAlert_ExcludedRunDate(t *testing.T) {
	const date = "2026-11-29"
	shutdown := &types.ExclusionConfig{Calendars: []string{"company-shutdown"}}
	const covers = `{"calendars":{"company-shutdown":[{"from":"2026-11-28","to":"2026-11-30"}]}}`
	now := time.Date(2026, 11, 30, 9, 30, 0, 0, time.UTC)
	tests := []struct {
		name        string
		exclude     *types.ExclusionConfig
		mapping     string // the mapping row's JSON; "" means no row
		noConfig    bool
		failSK      string // GetItem fails for this SK
		alertType   string
		wantPublish int
	}{
		{name: "excluded breach", exclude: &types.ExclusionConfig{Dates: []string{date}}, alertType: "SLA_BREACH"},
		{name: "excluded warning", exclude: &types.ExclusionConfig{Dates: []string{date}}, alertType: "SLA_WARNING"},
		{name: "Sunday excluded by weekends", exclude: &types.ExclusionConfig{Weekends: true}, alertType: "SLA_BREACH"},
		{name: "other date excluded", exclude: &types.ExclusionConfig{Dates: []string{"2026-11-30"}}, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "excluded by shared calendar", exclude: shutdown, mapping: covers, alertType: "SLA_BREACH"},
		{name: "shared calendar misses the date", exclude: shutdown, mapping: `{"calendars":{"company-shutdown":["2026-12-24"]}}`, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "unknown shared calendar", exclude: shutdown, mapping: `{}`, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "unreadable mapping row", exclude: shutdown, mapping: `{`, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "mapping read fails", exclude: shutdown, mapping: covers, failSK: types.MappingSK, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "no config", noConfig: true, alertType: "SLA_BREACH", wantPublish: 1},
		{name: "config read fails", failSK: types.ConfigSK, alertType: "SLA_BREACH", wantPublish: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			putRun(mem, date)
			if !tt.noConfig {
				mem.Put("control", configItem(t, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"},
					Schedule: types.ScheduleConfig{Exclude: tt.exclude}}))
			}
			if tt.mapping != "" {
				mem.Put("control", map[string]ddbtypes.AttributeValue{
					"PK":      &ddbtypes.AttributeValueMemberS{Value: types.MappingPK},
					"SK":      &ddbtypes.AttributeValueMemberS{Value: types.MappingSK},
					"mapping": &ddbtypes.AttributeValueMemberS{Value: tt.mapping},
				})
			}
			if tt.failSK != "" {
				get := fake.GetItemFn
				fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
					if in.Key["SK"].(*ddbtypes.AttributeValueMemberS).Value == tt.failSK {
						return nil, errors.New("get failed")
					}
					return get(ctx, in)
				}
			}
			d := testDeps(fake, now)
			eb := &countingEventBridge{}
			d.EventBridge, d.EventBusName = eb, "bus"

			out, err := sla.HandleSLAMonitor(context.Background(), d, lambda.SLAMonitorInput{
				Mode: "fire-alert", PipelineID: "p", ScheduleID: "stream", Date: date,
				AlertType: tt.alertType, BreachAt: "2026-11-30T10:00:00Z",
			})

			if err != nil {
				t.Fatalf("fire-alert: %v", err)
			}
			if want := (lambda.SLAMonitorOutput{AlertType: tt.alertType, FiredAt: "2026-11-30T09:30:00Z"}); out != want {
				t.Errorf("output = %+v, want %+v", out, want)
			}
			if eb.calls != tt.wantPublish {
				t.Errorf("published %d events, want %d", eb.calls, tt.wantPublish)
			}
		})
	}
}

// TestSLAFireAlert_DateWithVerdict: a schedule that fires while a rerun holds
// the row RUNNING publishes nothing once the date has an SLA verdict; without
// one, the warning and breach still go out.
func TestSLAFireAlert_DateWithVerdict(t *testing.T) {
	const date = "2026-03-10"
	met, breach := string(types.EventSLAMet), string(types.EventSLABreach)
	tests := []struct {
		name, verdict, alertType string
		wantPublish              int
	}{
		{name: "MetWarning", verdict: met, alertType: "SLA_WARNING"},
		{name: "MetBreach", verdict: met, alertType: "SLA_BREACH"},
		{name: "BreachedBreach", verdict: breach, alertType: "SLA_BREACH"},
		{name: "NoVerdictWarning", alertType: "SLA_WARNING", wantPublish: 1},
		{name: "NoVerdictBreach", alertType: "SLA_BREACH", wantPublish: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			row := map[string]ddbtypes.AttributeValue{
				"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
				"SK":     &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("stream", date)},
				"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
			}
			if tt.verdict != "" {
				row["slaVerdict"] = &ddbtypes.AttributeValueMemberS{Value: tt.verdict}
			}
			mem.Put("control", row)
			d := testDeps(fake, time.Date(2026, 3, 11, 9, 30, 0, 0, time.UTC))
			eb := &countingEventBridge{}
			d.EventBridge, d.EventBusName = eb, "bus"

			if _, err := sla.HandleSLAMonitor(context.Background(), d, lambda.SLAMonitorInput{
				Mode: "fire-alert", PipelineID: "p", ScheduleID: "stream", Date: date,
				AlertType: tt.alertType, BreachAt: "2026-03-11T10:00:00Z",
			}); err != nil {
				t.Fatalf("fire-alert: %v", err)
			}

			if eb.calls != tt.wantPublish {
				t.Fatalf("published %d events, want %d", eb.calls, tt.wantPublish)
			}
		})
	}
}

// TestSLAFireAlert_RunCheck: for a run with no TRIGGER# row under either
// schedule id, a warning or breach publishes nothing and logs why when the
// pipeline is in dry run or the run has no RUN# row. A run that started
// alerts, in dry run too. A RUN# row that does not read, or a failed config,
// trigger or RUN# read, logs and alerts.
func TestSLAFireAlert_RunCheck(t *testing.T) {
	const (
		date, hour = "2026-03-10", "2026-03-10T05"
		dropped    = `level=INFO msg="suppressing SLA alert" reason="run is no longer expected" pipeline=p schedule=stream date=`
		dryRun     = `level=INFO msg="suppressing SLA alert" reason="dry run has not started" pipeline=p schedule=stream date=`
		failed     = `level=WARN msg="run lookup failed in fire-alert, proceeding with alert" pipeline=p`
		badRow     = `level=WARN msg="run row does not read in fire-alert, proceeding with alert" pipeline=p schedule=stream date=2026-03-10`
	)
	tests := []struct {
		name, date string
		dryRun     bool
		run        string   // the RUN# row's key; "" means no row
		attrs      []string // the RUN# row's other attributes
		trigger    string   // schedule id of a RUNNING trigger row; "" means none
		alertFor   string   // the alert's schedule id; "" means stream
		failSK     string   // GetItem fails for this SK
		wantQuiet  bool
		wantLog    string
	}{
		{name: "run row", date: date, run: date},
		{name: "no run or trigger row", date: date, wantQuiet: true, wantLog: dropped + date},
		{name: "hourly run row", date: hour, run: hour},
		{name: "hourly run with only a daily row", date: hour, run: date, wantQuiet: true, wantLog: dropped + hour},
		{name: "run row with a bad time", date: date, run: date, attrs: []string{"slaBreachAt", "ten"}, wantLog: badRow},
		{name: "run row from the schedule", date: date, run: date, attrs: []string{"scheduledFrom", "0123456789abcdef", "slaBreachAt", date + "T10:00:00Z"}},
		{name: "started under the alert's schedule", date: date, trigger: "stream"},
		{name: "started under cron, include now", date: date, trigger: "cron"},
		{name: "started under stream, cron now", date: date, trigger: "stream", alertFor: "cron"},
		{name: "dry run", date: date, dryRun: true, run: date, wantQuiet: true, wantLog: dryRun + date},
		{name: "dry run, started under the alert's schedule", date: date, dryRun: true, run: date, trigger: "stream"},
		{name: "dry run, started under the other schedule", date: date, dryRun: true, run: date, trigger: "cron"},
		{name: "dry run, trigger read fails for the alert's schedule", date: date, dryRun: true, run: date, failSK: types.TriggerSK("stream", date)},
		{name: "dry run, trigger read fails for the other schedule", date: date, dryRun: true, run: date, failSK: types.TriggerSK("cron", date), wantLog: failed},
		{name: "config read fails", date: date, dryRun: true, run: date, failSK: types.ConfigSK},
		{name: "run read fails", date: date, failSK: types.RunSK(date), wantLog: failed},
		{name: "trigger read fails for the alert's schedule", date: date, failSK: types.TriggerSK("stream", date)},
		{name: "trigger read fails for the other schedule", date: date, failSK: types.TriggerSK("cron", date), wantLog: failed},
	}
	for _, tt := range tests {
		for _, alertType := range []string{"SLA_WARNING", "SLA_BREACH"} {
			t.Run(tt.name+"/"+alertType, func(t *testing.T) {
				fake, mem := storetest.NewMem()
				mem.Put("control", configItem(t, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}, DryRun: tt.dryRun}))
				if tt.run != "" {
					putRun(mem, tt.run, tt.attrs...)
				}
				if tt.trigger != "" {
					mem.Put("control", map[string]ddbtypes.AttributeValue{
						"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
						"SK":     &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(tt.trigger, tt.date)},
						"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
					})
				}
				get := fake.GetItemFn
				fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
					if in.Key["SK"].(*ddbtypes.AttributeValueMemberS).Value == tt.failSK {
						return nil, errors.New("get failed")
					}
					return get(ctx, in)
				}
				d, logs := testDeps(fake, time.Date(2026, 3, 11, 9, 30, 0, 0, time.UTC)), &bytes.Buffer{}
				eb := &countingEventBridge{}
				d.EventBridge, d.EventBusName, d.Logger = eb, "bus", slog.New(slog.NewTextHandler(logs, nil))

				out, err := sla.HandleSLAMonitor(context.Background(), d, lambda.SLAMonitorInput{
					Mode: "fire-alert", PipelineID: "p", ScheduleID: cmp.Or(tt.alertFor, "stream"), Date: tt.date,
					AlertType: alertType, BreachAt: "2026-03-11T10:00:00Z",
				})

				if want := (lambda.SLAMonitorOutput{AlertType: alertType, FiredAt: "2026-03-11T09:30:00Z"}); err != nil || out != want {
					t.Fatalf("fire-alert = %+v, %v, want %+v", out, err, want)
				}
				want := []string{alertType}
				if tt.wantQuiet {
					want = nil
				}
				if !slices.Equal(eb.detailTypes, want) {
					t.Errorf("published %v, want %v", eb.detailTypes, want)
				}
				if !strings.Contains(logs.String(), tt.wantLog) {
					t.Errorf("logs = %s, want a line with %s", logs, tt.wantLog)
				}
			})
		}
	}
}
