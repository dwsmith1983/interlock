package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestRecordSLAVerdict: the first verdict is set on the date's trigger row and
// kept through a second call and every trigger writer that updates the row
// (reset, completion, status, failure and stale close). A missing row is
// never created.
func TestRecordSLAVerdict(t *testing.T) {
	ctx := context.Background()
	const date = "2026-03-10"
	pk, sk := types.PipelinePK("p"), types.TriggerSK("stream", date)
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: pk}, "SK": &ddbtypes.AttributeValueMemberS{Value: sk},
		"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusCompleted},
	})
	verdict := func() string {
		t.Helper()
		rec, err := s.GetTrigger(ctx, "p", "stream", date)
		if err != nil || rec == nil {
			t.Fatalf("GetTrigger = %v, %v", rec, err)
		}
		return rec.SLAVerdict
	}

	if err := s.RecordSLAVerdict(ctx, "p", "stream", date, string(types.EventSLAMet)); err != nil {
		t.Fatalf("RecordSLAVerdict: %v", err)
	}
	if got := verdict(); got != string(types.EventSLAMet) {
		t.Fatalf("slaVerdict = %q, want SLA_MET", got)
	}
	if err := s.RecordSLAVerdict(ctx, "p", "stream", date, string(types.EventSLABreach)); err != nil {
		t.Fatalf("second RecordSLAVerdict = %v, want nil", err)
	}
	if got := verdict(); got != string(types.EventSLAMet) {
		t.Errorf("slaVerdict after a second call = %q, want the first, SLA_MET", got)
	}

	// Each writer that updates the row: reset, stale close, completion, status, failure.
	now, running := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC), types.TriggerStatusRunning
	s.Now = func() time.Time { return now }
	done := func(err error) (bool, error) { return true, err }
	for i, step := range []func() (bool, error){
		func() (bool, error) { return s.ResetTriggerLock(ctx, "p", "stream", date, time.Hour) },
		func() (bool, error) { return s.FailStaleTrigger(ctx, "p", "stream", date, now.Add(time.Hour).Unix()) },
		func() (bool, error) { return done(s.MarkTriggerCompleted(ctx, "p", "stream", date, now)) },
		func() (bool, error) { return done(s.SetTriggerStatus(ctx, "p", "stream", date, running)) },
		func() (bool, error) { return s.FailTriggerUnlessCompleted(ctx, "p", "stream", date) },
	} {
		if applied, err := step(); err != nil || !applied {
			t.Fatalf("writer %d = %v, %v, want applied", i, applied, err)
		}
		if got := verdict(); got != string(types.EventSLAMet) {
			t.Errorf("slaVerdict after writer %d = %q, want SLA_MET", i, got)
		}
	}

	if err := s.RecordSLAVerdict(ctx, "p", "stream", "2026-03-11", string(types.EventSLAMet)); err != nil {
		t.Fatalf("RecordSLAVerdict without a row = %v, want nil", err)
	}
	if item := mem.Get("control", pk, types.TriggerSK("stream", "2026-03-11")); item != nil {
		t.Errorf("a missing row was created: %v", item)
	}
}

// TestRecordSLAVerdict_ClientError: an error other than a failed condition is
// returned, wrapped with the row it was for.
func TestRecordSLAVerdict_ClientError(t *testing.T) {
	s := storetest.NewStore(&storetest.FakeDynamo{
		UpdateItemFn: func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
			return nil, errors.New("throttled")
		},
	})
	err := s.RecordSLAVerdict(context.Background(), "p", "stream", "2026-03-10", string(types.EventSLAMet))
	if err == nil || !strings.Contains(err.Error(), `record SLA verdict "p"/stream/2026-03-10: throttled`) {
		t.Errorf("err = %v, want it wrapped with the row", err)
	}
}
