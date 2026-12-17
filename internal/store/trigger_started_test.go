package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestMarkTriggerStarted: the start time goes on an existing trigger row in UTC,
// keeping its status and TTL; a missing row is reported and not created.
func TestMarkTriggerStarted(t *testing.T) {
	ctx, at := context.Background(), time.Date(2026, 3, 10, 17, 5, 0, 0, time.FixedZone("JST", 9*3600))
	pk, sk := types.PipelinePK("p"), types.TriggerSK("cron", "2026-03-10")
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)

	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", at, ""); !errors.Is(err, store.ErrTriggerNotFound) {
		t.Fatalf("MarkTriggerStarted without a row = %v, want ErrTriggerNotFound", err)
	}
	if item := mem.Get("control", pk, sk); item != nil {
		t.Fatalf("a missing row was created: %v", item)
	}

	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: pk}, "SK": &ddbtypes.AttributeValueMemberS{Value: sk},
		"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning}, "ttl": &ddbtypes.AttributeValueMemberN{Value: "1"},
	})
	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", at, ""); err != nil {
		t.Fatalf("MarkTriggerStarted: %v", err)
	}
	rec, err := s.GetTrigger(ctx, "p", "cron", "2026-03-10")
	if err != nil || rec == nil {
		t.Fatalf("GetTrigger = %v, %v", rec, err)
	}
	if rec.StartedAt != "2026-03-10T08:05:00Z" || rec.Status != types.TriggerStatusRunning || rec.TTL != 1 {
		t.Errorf("row startedAt/status/ttl = %q %q %d, want 2026-03-10T08:05:00Z RUNNING 1", rec.StartedAt, rec.Status, rec.TTL)
	}
}

// TestMarkTriggerStartedLaunching: the same run finding its own mark gets
// ErrLaunchInterrupted and changes nothing, another run takes the mark over,
// and ClearLaunching removes only the named run's mark.
func TestMarkTriggerStartedLaunching(t *testing.T) {
	ctx := context.Background()
	first, later := time.Date(2026, 3, 10, 8, 0, 0, 0, time.UTC), time.Date(2026, 3, 10, 9, 0, 0, 0, time.UTC)
	pk, sk := types.PipelinePK("p"), types.TriggerSK("cron", "2026-03-10")
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	launching := func() string {
		v, _ := mem.Get("control", pk, sk)["launching"].(*ddbtypes.AttributeValueMemberS)
		if v == nil {
			return ""
		}
		return v.Value
	}

	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", first, "run-1"); !errors.Is(err, store.ErrTriggerNotFound) {
		t.Fatalf("MarkTriggerStarted without a row = %v, want ErrTriggerNotFound", err)
	}
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: pk}, "SK": &ddbtypes.AttributeValueMemberS{Value: sk},
		"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
	})
	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", first, "run-1"); err != nil || launching() != "run-1" {
		t.Fatalf("first mark = %v, launching %q; want nil, run-1", err, launching())
	}
	err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", later, "run-1")
	if !errors.Is(err, store.ErrLaunchInterrupted) || errors.Is(err, store.ErrTriggerNotFound) {
		t.Fatalf("second mark by the same run = %v, want ErrLaunchInterrupted", err)
	}
	if rec, _ := s.GetTrigger(ctx, "p", "cron", "2026-03-10"); rec == nil || rec.StartedAt != "2026-03-10T08:00:00Z" {
		t.Errorf("trigger row after the refused mark = %+v, want startedAt 2026-03-10T08:00:00Z", rec)
	}

	if err := s.ClearLaunching(ctx, "p", "cron", "2026-03-10", "run-0"); err != nil || launching() != "run-1" {
		t.Errorf("ClearLaunching for another run = %v, launching %q; want nil, run-1 kept", err, launching())
	}
	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", later, "run-1-r1"); err != nil || launching() != "run-1-r1" {
		t.Fatalf("mark by the next run = %v, launching %q; want nil, run-1-r1", err, launching())
	}
	if err := s.ClearLaunching(ctx, "p", "cron", "2026-03-10", "run-1-r1"); err != nil || launching() != "" {
		t.Errorf("ClearLaunching = %v, launching %q; want nil and no mark", err, launching())
	}
	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", later, "run-1-r1"); err != nil {
		t.Errorf("mark after the clear = %v, want nil", err)
	}
}
