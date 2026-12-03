package lambda

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebTypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// testEventBridge is a local EventBridgeAPI implementation for white-box tests.
type testEventBridge struct {
	failedEntryCount int32
	calls            int
	err              error
	last             *eventbridge.PutEventsInput
	onPut            func() // called on each PutEvents before it answers
}

func (t *testEventBridge) PutEvents(_ context.Context, in *eventbridge.PutEventsInput, _ ...func(*eventbridge.Options)) (*eventbridge.PutEventsOutput, error) {
	t.calls++
	t.last = in
	if t.onPut != nil {
		t.onPut()
	}
	if t.err != nil {
		return nil, t.err
	}
	if t.failedEntryCount > 0 {
		errCode := "InternalError"
		errMsg := "simulated partial failure"
		return &eventbridge.PutEventsOutput{
			FailedEntryCount: t.failedEntryCount,
			Entries: []ebTypes.PutEventsResultEntry{
				{ErrorCode: &errCode, ErrorMessage: &errMsg},
			},
		}, nil
	}
	return &eventbridge.PutEventsOutput{}, nil
}

func TestPublishEvent_PartialFailure(t *testing.T) {
	d := &Deps{
		EventBridge:  &testEventBridge{failedEntryCount: 1},
		EventBusName: "test-bus",
		NowFunc:      func() time.Time { return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC) },
	}

	err := PublishEvent(context.Background(), d, "test.event", "pipeline-1", "cron", "2025-01-01", "test message")
	if err == nil {
		t.Fatal("expected error for partial failure, got nil")
	}
	if !strings.Contains(err.Error(), "partial failure") {
		t.Errorf("expected error to contain 'partial failure', got: %s", err.Error())
	}
	if !strings.Contains(err.Error(), "InternalError") {
		t.Errorf("expected error to contain 'InternalError', got: %s", err.Error())
	}
}

// TestPublishEvent_NoOpAndError: without a client or a bus name nothing is
// sent; a client error comes back wrapped with the event type.
func TestPublishEvent_NoOpAndError(t *testing.T) {
	now := func() time.Time { return time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC) }
	publish := func(d *Deps) error {
		return PublishEvent(context.Background(), d, "test.event", "pipeline-1", "cron", "2025-01-01", "test message")
	}

	if err := publish(&Deps{EventBusName: "test-bus", NowFunc: now}); err != nil {
		t.Errorf("nil EventBridge: err = %v, want nil", err)
	}

	eb := &testEventBridge{}
	if err := publish(&Deps{EventBridge: eb, NowFunc: now}); err != nil || eb.calls != 0 {
		t.Errorf("empty bus: err = %v, calls = %d, want nil and 0", err, eb.calls)
	}

	throttled := errors.New("throttled")
	err := publish(&Deps{EventBridge: &testEventBridge{err: throttled}, EventBusName: "test-bus", NowFunc: now})
	if err == nil || !strings.Contains(err.Error(), "publish test.event event:") || !errors.Is(err, throttled) {
		t.Errorf("client error: err = %v, want it to wrap %v as publish test.event event", err, throttled)
	}
}

// TestPublishEvent_SendsDetail: a published event carries its detail map and,
// with no NowFunc, a wall-clock timestamp.
func TestPublishEvent_SendsDetail(t *testing.T) {
	eb := &testEventBridge{}
	before := time.Now()
	err := PublishEvent(context.Background(), &Deps{EventBridge: eb, EventBusName: "test-bus"},
		"test.event", "pipeline-1", "cron", "2025-01-01", "test message", map[string]interface{}{"k": "v"})
	if err != nil || eb.calls != 1 {
		t.Fatalf("err = %v, calls = %d, want nil and 1", err, eb.calls)
	}
	var evt types.InterlockEvent
	if err := json.Unmarshal([]byte(*eb.last.Entries[0].Detail), &evt); err != nil {
		t.Fatal(err)
	}
	if evt.Detail["k"] != "v" || evt.PipelineID != "pipeline-1" {
		t.Errorf("event = %+v, want pipeline-1 with detail k=v", evt)
	}
	if evt.Timestamp.Before(before) || evt.Timestamp.After(time.Now()) {
		t.Errorf("timestamp %v is not the wall clock", evt.Timestamp)
	}
}

// TestPublishEvent_Criticality: with a mapping cache every event carries its
// pipeline's level, and a pipeline with no level, an event with no pipeline,
// a failed read or an unreadable row give critical. Without a cache the field
// is left out.
func TestPublishEvent_Criticality(t *testing.T) {
	row := func(mapping string) func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		return func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			return &dynamodb.GetItemOutput{Item: map[string]ddbtypes.AttributeValue{
				"mapping": &ddbtypes.AttributeValueMemberS{Value: mapping},
			}}, nil
		}
	}
	mapped := row(`{"pipelines":{"orders-daily":{"criticality":"high"}}}`)
	readFails := errors.New("throttled")
	tests := []struct {
		name     string
		getItem  func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error)
		pipeline string
		want     string // "" means no criticality key
		warns    string
	}{
		{name: "mapped", getItem: mapped, pipeline: "orders-daily", want: "high"},
		{name: "unmapped pipeline", getItem: mapped, pipeline: "other", want: "critical"},
		{name: "no pipeline", getItem: mapped, pipeline: "", want: "critical"},
		{name: "failed read", pipeline: "orders-daily", want: "critical", warns: "throttled",
			getItem: func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) { return nil, readFails }},
		{name: "unreadable row", getItem: row(`not json`), pipeline: "orders-daily", want: "critical", warns: "mapping row unreadable"},
		{name: "no cache", pipeline: "orders-daily"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var logs bytes.Buffer
			eb := &testEventBridge{}
			d := &Deps{EventBridge: eb, EventBusName: "test-bus", Logger: slog.New(slog.NewTextHandler(&logs, nil))}
			if tt.getItem != nil {
				d.Mapping = store.NewMappingCache(storetest.NewStore(&storetest.FakeDynamo{GetItemFn: tt.getItem}), time.Minute)
			}

			if err := PublishEvent(context.Background(), d, "JOB_FAILED", tt.pipeline, "cron", "2026-11-30", "m"); err != nil || eb.calls != 1 {
				t.Fatalf("err = %v, calls = %d, want nil and 1", err, eb.calls)
			}
			var raw map[string]any
			if err := json.Unmarshal([]byte(*eb.last.Entries[0].Detail), &raw); err != nil {
				t.Fatal(err)
			}
			got, present := raw["criticality"]
			if tt.want == "" && present {
				t.Errorf("criticality = %v, want no key", got)
			}
			if tt.want != "" && got != tt.want {
				t.Errorf("criticality = %v, want %q", got, tt.want)
			}
			if tt.warns != "" && (!strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), tt.warns)) {
				t.Errorf("log = %q, want a warning naming %q", logs.String(), tt.warns)
			}
			if tt.warns == "" && logs.Len() > 0 {
				t.Errorf("log = %q, want nothing", logs.String())
			}
		})
	}
}

// TestEventSummary: the summary leads with the upper-cased level and names
// the pipeline, type and date; the key needs a pipeline and a date.
func TestEventSummary(t *testing.T) {
	tests := []struct {
		name, level, eventType, pipeline, date string
		detail                                 map[string]interface{}
		summary, key                           string
	}{
		{name: "pipeline and date", level: "critical", eventType: "RETRY_EXHAUSTED", pipeline: "orders-daily", date: "2026-11-30",
			summary: "CRITICAL orders-daily RETRY_EXHAUSTED 2026-11-30 key=orders-daily#2026-11-30#RETRY_EXHAUSTED",
			key:     "orders-daily#2026-11-30#RETRY_EXHAUSTED"},
		{name: "no pipeline", level: "critical", eventType: "WATCHDOG_DEGRADED", pipeline: "", date: "2026-11-30",
			summary: "CRITICAL interlock WATCHDOG_DEGRADED"},
		{name: "no date", level: "high", eventType: "CONFIG_INVALID", pipeline: "orders-daily", date: "",
			summary: "HIGH orders-daily CONFIG_INVALID"},
		{name: "no level", level: "", eventType: "JOB_FAILED", pipeline: "orders-daily", date: "2026-11-30",
			summary: "orders-daily JOB_FAILED 2026-11-30 key=orders-daily#2026-11-30#JOB_FAILED",
			key:     "orders-daily#2026-11-30#JOB_FAILED"},
		{name: "non-critical", level: "non-critical", eventType: "SLA_BREACH", pipeline: "orders-daily", date: "2026-11-30",
			summary: "NON-CRITICAL orders-daily SLA_BREACH 2026-11-30 key=orders-daily#2026-11-30#SLA_BREACH",
			key:     "orders-daily#2026-11-30#SLA_BREACH"},
		{name: "reminders stopped", level: "critical", eventType: "REMINDERS_STOPPED", pipeline: "p", date: "2026-11-30",
			detail:  map[string]interface{}{"problemType": "SCHEDULE_MISSED", "by": "jsmith"},
			summary: "CRITICAL p SCHEDULE_MISSED 2026-11-30 (reminders stopped by jsmith) key=p#2026-11-30#SCHEDULE_MISSED",
			key:     "p#2026-11-30#SCHEDULE_MISSED"},
		{name: "reminders stopped, no by", level: "high", eventType: "REMINDERS_STOPPED", pipeline: "p", date: "2026-11-30",
			detail:  map[string]interface{}{"problemType": "SLA_BREACH"},
			summary: "HIGH p SLA_BREACH 2026-11-30 (reminders stopped) key=p#2026-11-30#SLA_BREACH",
			key:     "p#2026-11-30#SLA_BREACH"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			summary, key := eventSummary(tt.level, tt.eventType, tt.pipeline, tt.date, tt.detail)
			if summary != tt.summary || key != tt.key {
				t.Errorf("eventSummary = (%q, %q), want (%q, %q)", summary, key, tt.summary, tt.key)
			}
		})
	}
}

// TestPublishEvent_SummaryAndProblemKey: the published detail carries the
// summary and the problem key.
func TestPublishEvent_SummaryAndProblemKey(t *testing.T) {
	eb := &testEventBridge{}
	d := &Deps{EventBridge: eb, EventBusName: "test-bus", Logger: slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))}
	d.Store = storetest.NewStore(&storetest.FakeDynamo{
		GetItemFn: func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
			return &dynamodb.GetItemOutput{Item: map[string]ddbtypes.AttributeValue{
				"mapping": &ddbtypes.AttributeValueMemberS{Value: `{"pipelines":{"orders-daily":{"criticality":"critical"}}}`},
			}}, nil
		},
	})
	d.Mapping = store.NewMappingCache(d.Store, time.Minute)

	if err := PublishEvent(context.Background(), d, "RETRY_EXHAUSTED", "orders-daily", "cron", "2026-11-30", "m"); err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal([]byte(*eb.last.Entries[0].Detail), &raw); err != nil {
		t.Fatal(err)
	}
	if want := "CRITICAL orders-daily RETRY_EXHAUSTED 2026-11-30 key=orders-daily#2026-11-30#RETRY_EXHAUSTED"; raw["summary"] != want {
		t.Errorf("summary = %v, want %q", raw["summary"], want)
	}
	if want := "orders-daily#2026-11-30#RETRY_EXHAUSTED"; raw["problemKey"] != want {
		t.Errorf("problemKey = %v, want %q", raw["problemKey"], want)
	}

	// An event with no pipeline has a summary and no problemKey key.
	if err := PublishEvent(context.Background(), d, "WATCHDOG_DEGRADED", "", "", "2026-11-30", "m"); err != nil {
		t.Fatal(err)
	}
	raw = nil
	if err := json.Unmarshal([]byte(*eb.last.Entries[0].Detail), &raw); err != nil {
		t.Fatal(err)
	}
	if got, present := raw["problemKey"]; present || raw["summary"] != "CRITICAL interlock WATCHDOG_DEGRADED" {
		t.Errorf("no pipeline: summary = %v, problemKey = %v (present %v), want CRITICAL interlock WATCHDOG_DEGRADED and no key", raw["summary"], got, present)
	}
}
