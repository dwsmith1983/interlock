package stream

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

type healWorld func(t *testing.T) (*lambda.Deps, *storetest.Mem, *recordingEventBridge)

// lateWorld is manualRerunWorld for a successful run with opts applied.
func lateWorld(opts ...func(*types.PipelineConfig)) healWorld {
	return func(t *testing.T) (*lambda.Deps, *storetest.Mem, *recordingEventBridge) {
		return manualRerunWorld(t, httpJobConfig, types.JobEventSuccess, opts...)
	}
}

// postRunWorld is pipeline p with a post-run rule on "row-count" (DriftField
// count, threshold 0, watch window 6h), its 2026-03-10 run COMPLETED at 12:00
// with a success and a baseline count of 100, and the clock at now.
func postRunWorld(now string) healWorld {
	return func(t *testing.T) (*lambda.Deps, *storetest.Mem, *recordingEventBridge) {
		threshold := 0.0
		d, mem, _, eb := jobWorld(t, types.PipelineConfig{
			Pipeline: types.PipelineIdentity{ID: "p"},
			Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}},
			Job:      types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
			PostRun: &types.PostRunConfig{Rules: []types.ValidationRule{{Key: "row-count", Check: types.CheckExists}},
				DriftField: "count", DriftThreshold: &threshold, WatchWindow: "6h"},
		})
		mem.Put("control", completedRow(manualDate, "2026-03-10T12:00:00Z"))
		mem.Put("joblog", jobRow(manualDate, types.JobEventSuccess))
		if err := d.Store.WriteSensor(context.Background(), "p", "postrun-baseline#"+manualDate,
			map[string]interface{}{"row-count": map[string]interface{}{"count": 100}}); err != nil {
			t.Fatal(err)
		}
		at := mustTime(t, now)
		d.NowFunc = func() time.Time { return at }
		d.Store.Now = func() time.Time { return at }
		return d, mem, eb
	}
}

// failOnce fails d's next store call named by spec, "GetItem:<SK prefix>" or "PutItem:<SK prefix>".
func failOnce(d *lambda.Deps, spec string) {
	fake, n := d.Store.Client.(*storetest.FakeDynamo), 1
	op, prefix, _ := strings.Cut(spec, ":")
	failing := func(call string, key map[string]ddbtypes.AttributeValue) bool {
		hit := n > 0 && call == op && strings.HasPrefix(strAttr(key["SK"]), prefix)
		if hit {
			n--
		}
		return hit
	}
	get, put := fake.GetItemFn, fake.PutItemFn
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		if failing("GetItem", in.Key) {
			return nil, errors.New("dynamodb throttled")
		}
		return get(ctx, in)
	}
	fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		if failing("PutItem", in.Item) {
			return nil, errors.New("dynamodb throttled")
		}
		return put(ctx, in)
	}
}

// controlRows counts pipeline p's control rows whose SK begins with prefix.
func controlRows(mem *storetest.Mem, prefix string) int {
	n := 0
	for _, row := range mem.Items("control") {
		if strings.HasPrefix(strAttr(row["SK"]), prefix) {
			n++
		}
	}
	return n
}

// TestStreamHealErrors: a failed write that heals a date or a failed publish
// of an event a person acts on fails the record, naming the step, with no
// rerun request and no manual rerun marker written. The redelivery, with the
// failure gone, publishes the event, writes the one rerun request and starts
// nothing. A repeated event is allowed.
func TestStreamHealErrors(t *testing.T) {
	late, manual := string(types.EventLateDataArrival), string(types.EventManualRerunRequired)
	drift := string(types.EventPostRunDrift)
	age48h := func(c *types.PipelineConfig) { c.Job.MaxAutoRerunAge = "48h" }
	cutoffPassed := func(c *types.PipelineConfig) {
		c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = "12:30", 0
	}
	runningWorld := func(t *testing.T) (*lambda.Deps, *storetest.Mem, *recordingEventBridge) {
		d, mem, eb := manualRerunWorld(t, httpJobConfig, types.JobEventSuccess)
		row := completedRow(manualDate, "")
		row["status"] = &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning}
		mem.Put("control", row)
		return d, mem, eb
	}
	tests := []struct {
		name        string
		world       healWorld
		record      events.DynamoDBEventRecord
		failType    string // the event type whose publish fails once
		failSK      string // or the store call that fails once (failOnce)
		wantErr     string
		wantEvents  []string // published over both deliveries
		wantRequest string   // the rerun request's reason after the redelivery; empty means none
	}{
		{name: "late data arrival, lock held", world: lateWorld(age48h), record: lateRecord(nil), failType: late,
			wantErr: `publish LATE_DATA_ARRIVAL for "p"/2026-03-10`, wantEvents: []string{late}, wantRequest: "late-data"},
		{name: "late data arrival, cutoff passed", world: lateWorld(age48h, cutoffPassed), record: lateRecord(nil), failType: late,
			wantErr: `publish LATE_DATA_ARRIVAL for "p"/2026-03-10`, wantEvents: []string{late}, wantRequest: "late-data"},
		{name: "late data trigger read", world: lateWorld(age48h), record: lateRecord(nil), failSK: "GetItem:TRIGGER#",
			wantErr: `check late data for "p"/2026-03-10`, wantEvents: []string{late}, wantRequest: "late-data"},
		{name: "late data rerun request", world: lateWorld(age48h), record: lateRecord(nil), failSK: "PutItem:RERUN_REQUEST#",
			wantErr: `write late-data rerun request for "p"/2026-03-10`, wantEvents: []string{late, late}, wantRequest: "late-data"},
		{name: "manual rerun on late data", world: lateWorld(), record: lateRecord(nil), failType: manual,
			wantErr: `publish MANUAL_RERUN_REQUIRED for "p"/2026-03-10`, wantEvents: []string{late, late, manual}},
		{name: "manual rerun on a rerun request", world: lateWorld(), record: rerunRequestRecord("late-data", "2026-03-11T12:59:00Z"),
			failType: manual, wantErr: `publish MANUAL_RERUN_REQUIRED for "p"/2026-03-10`, wantEvents: []string{manual}},
		{name: "rerun rejected", world: runningWorld, record: rerunRequestRecord("manual", "2026-03-11T12:59:00Z"),
			failType: string(types.EventRerunRejected), wantErr: `publish RERUN_REJECTED for "p"/2026-03-10`,
			wantEvents: []string{string(types.EventRerunRejected)}},
		{name: "post-run failed", world: postRunWorld("2026-03-10T13:00:00Z"), record: postRunRecord("count", "100"),
			failType: string(types.EventPostRunFailed), wantErr: `publish POST_RUN_FAILED for "p"/2026-03-10`,
			wantEvents: []string{string(types.EventPostRunFailed)}},
		{name: "post-run drift", world: postRunWorld("2026-03-10T13:00:00Z"), record: postRunRecord("count", "120"), failType: drift,
			wantErr: `publish POST_RUN_DRIFT for "p"/2026-03-10`, wantEvents: []string{drift}, wantRequest: "data-drift"},
		{name: "drift rerun request", world: postRunWorld("2026-03-10T13:00:00Z"), record: postRunRecord("count", "120"), failSK: "PutItem:RERUN_REQUEST#",
			wantErr: `write data-drift rerun request for "p"/2026-03-10`, wantEvents: []string{drift, drift}, wantRequest: "data-drift"},
		{name: "manual rerun on drift", world: postRunWorld("2026-03-10T19:00:00Z"), record: postRunRecord("count", "120"), failType: manual,
			wantErr: `publish MANUAL_RERUN_REQUIRED for "p"/2026-03-10`, wantEvents: []string{manual}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, eb := tt.world(t)
			if tt.failSK != "" {
				failOnce(d, tt.failSK)
			} else {
				eb.fail, eb.failType = 1, tt.failType
			}
			ctx := context.Background()

			err := handleRecord(ctx, d, tt.record)
			if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
				t.Fatalf("first delivery = %v, want an error naming %q", err, tt.wantErr)
			}
			if n, m := controlRows(mem, "RERUN_REQUEST#"), controlRows(mem, "SENSOR#manual-rerun-alert-"); n != 0 || m != 0 {
				t.Fatalf("after the failure: %d rerun requests, %d manual rerun markers; want none", n, m)
			}

			if err := handleRecord(ctx, d, tt.record); err != nil {
				t.Fatalf("redelivery: %v", err)
			}
			if got := publishedTypes(eb); !slices.Equal(got, tt.wantEvents) {
				t.Errorf("events = %v, want %v", got, tt.wantEvents)
			}
			req := mem.Get("control", types.PipelinePK("p"), types.RerunRequestSK("cron", manualDate))
			if got := strAttr(req["reason"]); got != tt.wantRequest || controlRows(mem, "RERUN_REQUEST#") > 1 {
				t.Errorf("rerun request reason = %q (%d rows), want %q", got, controlRows(mem, "RERUN_REQUEST#"), tt.wantRequest)
			}
			if want, got := slices.Contains(tt.wantEvents, manual), controlRows(mem, "SENSOR#manual-rerun-alert-"); (got == 1) != want {
				t.Errorf("manual rerun markers = %d, want one: %v", got, want)
			}
			if starts := d.SFNClient.(*countingSFN).calls; starts != 0 {
				t.Errorf("StartExecution calls = %d, want 0", starts)
			}
		})
	}
}

// TestStreamPublishFailureStaysLogged: an event published after a Step
// Functions start that fails to publish leaves the record handled, so the
// start is never repeated.
func TestStreamPublishFailureStaysLogged(t *testing.T) {
	rerunAccepted := func(t *testing.T) (*lambda.Deps, *storetest.Mem, *recordingEventBridge) {
		now := mustTime(t, "2026-03-10T13:00:00Z")
		d, mem, _, eb := rerunWorld(t, "1773133200000", &now)
		return d, mem, eb
	}
	tests := []struct {
		name       string
		world      healWorld
		record     events.DynamoDBEventRecord
		failType   types.EventDetailType
		wantStarts int
	}{
		{name: "job triggered after the start", world: lateWorld(), record: sensorRecord("2026-03-09"),
			failType: types.EventJobTriggered, wantStarts: 1},
		{name: "rerun accepted after the start", world: rerunAccepted, record: rerunRequestRecord("manual", "2026-03-10T12:59:00Z"),
			failType: types.EventRerunAccepted, wantStarts: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, _, eb := tt.world(t)
			eb.fail, eb.failType = 1, string(tt.failType)

			if err := handleRecord(context.Background(), d, tt.record); err != nil {
				t.Fatalf("handleRecord = %v, want nil", err)
			}
			if starts := d.SFNClient.(*countingSFN).calls; eb.fail != 0 || starts != tt.wantStarts || len(eb.events) != 0 {
				t.Errorf("publish failures left %d, starts %d, events %v; want 0, %d and none", eb.fail, starts, publishedTypes(eb), tt.wantStarts)
			}
		})
	}
}
