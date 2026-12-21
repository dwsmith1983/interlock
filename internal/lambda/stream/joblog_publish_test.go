package stream

import (
	"context"
	"maps"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/aws/aws-lambda-go/events"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestStreamJobRows_PublishGates: JOB_FAILED and JOB_COMPLETED come only from
// a new row (INSERT) with a valid date, for a configured pipeline that has a
// trigger row for that schedule and date. Anything else is logged and dropped.
func TestStreamJobRows_PublishGates(t *testing.T) {
	failed := map[string]interface{}{"event": types.JobEventFail, "error": "boom", "runId": "run-a", "category": string(types.FailurePermanent)}
	tests := []struct {
		name, eventName, date, event, pipeline string
		noTrigger, dryRun, noEvent, wantErr    bool
		ebFail                                 int
		wantType                               types.EventDetailType
		wantDetail                             map[string]interface{}
	}{
		{name: "fail row", eventName: "INSERT", date: testDate, event: types.JobEventFail, wantType: types.EventJobFailed, wantDetail: failed},
		{name: "timeout row", eventName: "INSERT", date: testDate, event: types.JobEventTimeout, wantType: types.EventJobFailed,
			wantDetail: map[string]interface{}{"event": types.JobEventTimeout, "error": "boom", "runId": "run-a", "category": string(types.FailurePermanent)}},
		{name: "success row", eventName: "INSERT", date: testDate, event: types.JobEventSuccess, wantType: types.EventJobCompleted},
		{name: "hourly date", eventName: "INSERT", date: testDate + "T05", event: types.JobEventFail, wantType: types.EventJobFailed, wantDetail: failed},
		{name: "MODIFY record", eventName: "MODIFY", date: testDate, event: types.JobEventFail},
		{name: "MODIFY success", eventName: "MODIFY", date: testDate, event: types.JobEventSuccess},
		{name: "junk date", eventName: "INSERT", date: "2026-13-45", event: types.JobEventFail},
		{name: "no config", eventName: "INSERT", date: testDate, event: types.JobEventFail, pipeline: "other"},
		{name: "no trigger row", eventName: "INSERT", date: testDate, event: types.JobEventSuccess, noTrigger: true},
		{name: "fail row without a trigger row", eventName: "INSERT", date: testDate, event: types.JobEventFail, noTrigger: true},
		{name: "dry run without its marker", eventName: "INSERT", date: testDate, event: types.JobEventFail, dryRun: true, noTrigger: true},
		{name: "infra-trigger-exhausted row", eventName: "INSERT", date: testDate, event: types.JobEventInfraTriggerExhausted},
		{name: "rerun-accepted row", eventName: "INSERT", date: testDate, event: types.JobEventRerunAccepted},
		{name: "no event attribute", eventName: "INSERT", date: testDate, event: types.JobEventFail, noEvent: true},
		{name: "publish fails", eventName: "INSERT", date: testDate, event: types.JobEventSuccess, ebFail: 1, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: cmpOr(tt.pipeline, "p")}, Job: types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig}, DryRun: tt.dryRun,
				Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}}}
			d, mem, _, eb := jobWorld(t, cfg)
			if !tt.noTrigger {
				mem.Put("control", map[string]ddbtypes.AttributeValue{
					"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
					"SK":     &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("cron", tt.date)},
					"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
				})
			}
			record := jobRecord(tt.eventName, tt.date, tt.event, types.FailurePermanent)
			if tt.noEvent {
				delete(record.Change.NewImage, "event")
			}
			eb.fail = tt.ebFail
			if err := handleRecord(context.Background(), d, record); (err != nil) != tt.wantErr {
				t.Fatalf("handleRecord error = %v, want an error: %v", err, tt.wantErr)
			}
			if tt.wantType == "" {
				if len(eb.events) != 0 {
					t.Errorf("events = %+v, want none", eb.events)
				}
				return
			}
			if len(eb.events) != 1 || eb.events[0].Type != string(tt.wantType) || !maps.Equal(eb.events[0].Detail, tt.wantDetail) {
				t.Errorf("events = %+v, want one %s with detail %v", eb.events, tt.wantType, tt.wantDetail)
			}
		})
	}
}

func cmpOr(s, def string) string {
	if s == "" {
		return def
	}
	return s
}

// TestStreamJobFail_TruncatesError: a row's error is cut to 2 KB on a UTF-8
// boundary before it reaches the message or the detail.
func TestStreamJobFail_TruncatesError(t *testing.T) {
	d, mem, _, eb := jobWorld(t, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}, Job: types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
		Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}}})
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")}, "SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("cron", testDate)},
	})
	record := jobRecord("INSERT", testDate, types.JobEventFail, "")
	long := strings.Repeat("a", 2047) + strings.Repeat("é", 1000) // byte 2048 falls inside an é
	record.Change.NewImage["error"] = events.NewStringAttribute(long)

	if err := handleRecord(context.Background(), d, record); err != nil {
		t.Fatalf("handleRecord: %v", err)
	}
	if len(eb.events) != 1 {
		t.Fatalf("events = %+v, want one", eb.events)
	}
	got, _ := eb.events[0].Detail["error"].(string)
	if got != strings.Repeat("a", 2047) || !utf8.ValidString(got) {
		t.Errorf("detail error = %d bytes (valid UTF-8 %v), want the 2047 bytes before the split rune", len(got), utf8.ValidString(got))
	}
	if msg := eb.events[0].Message; !strings.HasSuffix(msg, ": "+got) || len(msg) > 2048+64 {
		t.Errorf("message = %d bytes ending %q, want the cut error at its end", len(msg), msg[max(0, len(msg)-20):])
	}
}

// TestStreamJobCancelled: a fail row with category CANCELLED publishes one
// JOB_CANCELLED and no JOB_FAILED. For EMR and EMR Serverless the message
// names the causes other than an operator; no message claims an operator.
func TestStreamJobCancelled(t *testing.T) {
	tests := []struct {
		name     string
		jobType  types.TriggerType
		conf     map[string]interface{}
		ebFail   int
		wantMsg  string
		wantErr  bool
		wantNone bool
	}{
		{name: "http", jobType: types.TriggerHTTP, conf: httpJobConfig,
			wantMsg: "job cancelled for p, not retried: boom"},
		{name: "emr", jobType: types.TriggerEMR, conf: map[string]interface{}{"clusterId": "j-1", "stepName": "etl", "command": "s3://bucket/etl.jar"},
			wantMsg: "job cancelled for p (by an operator, or by EMR after another step failed or the cluster ended), not retried: boom"},
		{name: "emr-serverless", jobType: types.TriggerEMRServerless, conf: map[string]interface{}{"applicationId": "app-1", "jobName": "etl",
			"executionRoleArn": "arn:aws:iam::1:role/r", "entryPoint": "s3://bucket/etl.py"},
			wantMsg: "job for p cancelled by an operator, or ended by EMR Serverless at its execution timeout, not retried: boom"},
		{name: "publish fails", jobType: types.TriggerHTTP, conf: httpJobConfig, ebFail: 1, wantErr: true, wantNone: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, _, eb := jobWorld(t, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}, Job: types.JobConfig{Type: tt.jobType, Config: tt.conf, MaxRetries: 2},
				Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}}})
			mem.Put("control", map[string]ddbtypes.AttributeValue{
				"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")}, "SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("cron", testDate)},
			})
			eb.fail = tt.ebFail

			err := handleRecord(context.Background(), d, jobRecord("INSERT", testDate, types.JobEventFail, types.FailureCancelled))
			if (err != nil) != tt.wantErr {
				t.Fatalf("handleRecord error = %v, want an error: %v", err, tt.wantErr)
			}
			if tt.wantNone {
				if len(eb.events) != 0 {
					t.Errorf("events = %+v, want none", eb.events)
				}
				return
			}
			want := map[string]interface{}{"event": types.JobEventFail, "error": "boom", "runId": "run-a", "category": string(types.FailureCancelled)}
			if len(eb.events) != 1 || eb.events[0].Type != string(types.EventJobCancelled) || !maps.Equal(eb.events[0].Detail, want) {
				t.Fatalf("events = %+v, want one JOB_CANCELLED with detail %v", eb.events, want)
			}
			if eb.events[0].Message != tt.wantMsg {
				t.Errorf("message = %q, want %q", eb.events[0].Message, tt.wantMsg)
			}
		})
	}
}

// TestStreamJobOutcomeUnknown: a fail row with category OUTCOME_UNKNOWN
// publishes one JOB_OUTCOME_UNKNOWN, with the detail JOB_FAILED carries, and
// no JOB_FAILED.
func TestStreamJobOutcomeUnknown(t *testing.T) {
	d, mem, _, eb := jobWorld(t, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}, Job: types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig, MaxRetries: 2},
		Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}}})
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")}, "SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("cron", testDate)},
	})

	err := handleRecord(context.Background(), d, jobRecord("INSERT", testDate, types.JobEventFail, types.FailureOutcomeUnknown))
	want := map[string]interface{}{"event": types.JobEventFail, "error": "boom", "runId": "run-a", "category": string(types.FailureOutcomeUnknown)}
	if err != nil || len(eb.events) != 1 || eb.events[0].Type != string(types.EventJobOutcomeUnknown) || !maps.Equal(eb.events[0].Detail, want) {
		t.Fatalf("handleRecord = %v, events = %+v; want one JOB_OUTCOME_UNKNOWN with detail %v", err, eb.events, want)
	}
	const msg = "job outcome unknown for p, not retried: check whether the job ran, then rerun the date or stop the reminders: boom"
	if eb.events[0].Message != msg {
		t.Errorf("message = %q, want %q", eb.events[0].Message, msg)
	}
}
