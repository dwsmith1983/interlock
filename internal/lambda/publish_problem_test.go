package lambda

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestPublishEvent_OpensProblem: a repeating event for a pipeline and date
// whose level reminds opens its problem row before the publish. Other types,
// a level whose reminder is none, a missing pipeline or date and a deps
// without a mapping open none. A failed row write still publishes, and a
// failed publish leaves the row. The event carries problem=true exactly when
// the row write was tried, so the event-sink can open a row this one missed.
func TestPublishEvent_OpensProblem(t *testing.T) {
	const mapping = `{"pipelines":{"orders-daily":{"criticality":"critical"},"orders-weekly":{"criticality":"non-critical"}},` +
		`"levels":{"critical":{"reminder":"10m"},"non-critical":{"reminder":"none"}}}`
	now := time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC)
	tests := []struct {
		name, eventType, pipeline, date string
		detail                          map[string]interface{}
		noMapping, putFails             bool
		publishErr                      error
		wantRow                         bool
		wantCompletedAt                 string
	}{
		{name: "critical schedule missed", eventType: "SCHEDULE_MISSED", pipeline: "orders-daily", date: "2026-11-30", wantRow: true},
		{name: "stale run timed out", eventType: "SFN_TIMEOUT", pipeline: "orders-daily", date: "2026-11-30", wantRow: true},
		{name: "infrastructure failure", eventType: "INFRA_FAILURE", pipeline: "orders-daily", date: "2026-11-30", wantRow: true},
		{name: "job outcome unknown", eventType: "JOB_OUTCOME_UNKNOWN", pipeline: "orders-daily", date: "2026-11-30", wantRow: true},
		{name: "run overdue", eventType: "RUN_OVERDUE", pipeline: "orders-daily", date: "2026-11-30", wantRow: true},
		{name: "level reminder none", eventType: "SCHEDULE_MISSED", pipeline: "orders-weekly", date: "2026-11-30"},
		{name: "not a repeating type", eventType: "JOB_FAILED", pipeline: "orders-daily", date: "2026-11-30"},
		{name: "no pipeline", eventType: "SLA_BREACH", date: "2026-11-30"},
		{name: "no date", eventType: "SLA_BREACH", pipeline: "orders-daily"},
		{name: "no mapping", eventType: "SLA_BREACH", pipeline: "orders-daily", date: "2026-11-30", noMapping: true},
		{name: "manual rerun copies completedAt", eventType: "MANUAL_RERUN_REQUIRED", pipeline: "orders-daily", date: "2026-11-30",
			detail: map[string]interface{}{"completedAt": "2026-11-30T07:00:00Z"}, wantRow: true, wantCompletedAt: "2026-11-30T07:00:00Z"},
		{name: "failed row write still publishes", eventType: "RETRY_EXHAUSTED", pipeline: "orders-daily", date: "2026-11-30", putFails: true},
		{name: "failed publish leaves the row", eventType: "RETRY_EXHAUSTED", pipeline: "orders-daily", date: "2026-11-30",
			publishErr: errors.New("throttled"), wantRow: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			mem.Put("control", map[string]ddbtypes.AttributeValue{
				"PK": &ddbtypes.AttributeValueMemberS{Value: types.MappingPK}, "SK": &ddbtypes.AttributeValueMemberS{Value: types.MappingSK},
				"mapping": &ddbtypes.AttributeValueMemberS{Value: mapping},
			})
			if tt.putFails {
				fake.PutItemFn = func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
					return nil, errors.New("put throttled")
				}
			}
			s := storetest.NewStore(fake)
			s.Now = func() time.Time { return now }
			var logs bytes.Buffer
			rowAtPublish := false
			eb := &testEventBridge{err: tt.publishErr, onPut: func() {
				ps, err := s.ListOpenProblems(context.Background())
				rowAtPublish = err == nil && len(ps) == 1
			}}
			d := &Deps{Store: s, EventBridge: eb, EventBusName: "bus", Logger: slog.New(slog.NewTextHandler(&logs, nil))}
			if !tt.noMapping {
				d.Mapping = store.NewMappingCache(s, time.Minute)
			}

			err := PublishEvent(context.Background(), d, tt.eventType, tt.pipeline, "cron", tt.date, "m", tt.detail)
			if !errors.Is(err, tt.publishErr) || eb.calls != 1 {
				t.Fatalf("err = %v, calls = %d, want %v and 1", err, eb.calls, tt.publishErr)
			}
			var want []store.Problem
			if tt.wantRow {
				want = []store.Problem{{PipelineID: tt.pipeline, Schedule: "cron", Date: tt.date, Type: tt.eventType,
					FirstSeen: "2026-11-30T08:00:00Z", LastSent: "2026-11-30T08:00:00Z", CompletedAt: tt.wantCompletedAt, Count: 1}}
			}
			if got, err := s.ListOpenProblems(context.Background()); err != nil || !reflect.DeepEqual(got, want) || rowAtPublish != tt.wantRow {
				t.Errorf("rows = %+v, %v (written before publish = %v), want %+v", got, err, rowAtPublish, want)
			}
			var evt types.InterlockEvent
			if err := json.Unmarshal([]byte(*eb.last.Entries[0].Detail), &evt); err != nil || evt.Problem != (tt.wantRow || tt.putFails) {
				t.Errorf("problem = %v (%v), want %v", evt.Problem, err, tt.wantRow || tt.putFails)
			}
			if tt.putFails && (!strings.Contains(logs.String(), "level=WARN") || !strings.Contains(logs.String(), "put throttled")) {
				t.Errorf("log = %q, want a warning naming the write error", logs.String())
			}
		})
	}
}
