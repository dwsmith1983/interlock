package store_test

import (
	"context"
	"testing"
	"time"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestMarkTriggerCompleted: the row becomes COMPLETED with the completion time
// in UTC as completedAt and firstCompletedAt, and neither staleAt nor ttl,
// keeping startedAt; a later completion moves completedAt and keeps
// firstCompletedAt.
func TestMarkTriggerCompleted(t *testing.T) {
	ctx := context.Background()
	pk, sk := types.PipelinePK("p"), types.TriggerSK("stream", "2026-03-10")
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: pk}, "SK": &ddbtypes.AttributeValueMemberS{Value: sk},
		"status":    &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
		"staleAt":   &ddbtypes.AttributeValueMemberN{Value: "1"},
		"ttl":       &ddbtypes.AttributeValueMemberN{Value: "1"},
		"startedAt": &ddbtypes.AttributeValueMemberS{Value: "2026-03-10T11:00:00Z"},
	})

	at := time.Date(2026, 3, 10, 21, 0, 0, 900_000_000, time.FixedZone("JST", 9*3600))
	if err := s.MarkTriggerCompleted(ctx, "p", "stream", "2026-03-10", at); err != nil {
		t.Fatalf("MarkTriggerCompleted: %v", err)
	}
	rec, err := s.GetTrigger(ctx, "p", "stream", "2026-03-10")
	if err != nil || rec == nil {
		t.Fatalf("GetTrigger = %v, %v", rec, err)
	}
	if rec.Status != types.TriggerStatusCompleted || rec.CompletedAt != "2026-03-10T12:00:00Z" || rec.StaleAt != 0 || rec.TTL != 0 ||
		rec.StartedAt != "2026-03-10T11:00:00Z" {
		t.Errorf("row status/completedAt/staleAt/ttl/startedAt = %q %q %d %d %q, want COMPLETED 2026-03-10T12:00:00Z 0 0 2026-03-10T11:00:00Z",
			rec.Status, rec.CompletedAt, rec.StaleAt, rec.TTL, rec.StartedAt)
	}
	if rec.FirstCompletedAt != "2026-03-10T12:00:00Z" {
		t.Errorf("firstCompletedAt after the first completion = %q, want 2026-03-10T12:00:00Z", rec.FirstCompletedAt)
	}

	if err := s.MarkTriggerCompleted(ctx, "p", "stream", "2026-03-10", time.Date(2026, 3, 11, 8, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("second MarkTriggerCompleted: %v", err)
	}
	rec, err = s.GetTrigger(ctx, "p", "stream", "2026-03-10")
	if err != nil || rec == nil {
		t.Fatalf("GetTrigger = %v, %v", rec, err)
	}
	if rec.CompletedAt != "2026-03-11T08:00:00Z" || rec.FirstCompletedAt != "2026-03-10T12:00:00Z" {
		t.Errorf("completedAt/firstCompletedAt after the second completion = %q %q, want 2026-03-11T08:00:00Z 2026-03-10T12:00:00Z",
			rec.CompletedAt, rec.FirstCompletedAt)
	}
}

// TestMarkTriggerCompleted_RerunKeepsFirst: a date taken back to RUNNING for a
// rerun and completed again keeps the first success time in firstCompletedAt
// while completedAt moves to the rerun's.
func TestMarkTriggerCompleted_RerunKeepsFirst(t *testing.T) {
	ctx := context.Background()
	fake, _ := storetest.NewMem()
	s := storetest.NewStore(fake)
	first, rerun := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC), time.Date(2026, 3, 12, 9, 30, 0, 0, time.UTC)

	if err := s.MarkTriggerCompleted(ctx, "p", "stream", "2026-03-10", first); err != nil {
		t.Fatalf("first MarkTriggerCompleted: %v", err)
	}
	if ok, err := s.ResetTriggerLock(ctx, "p", "stream", "2026-03-10", time.Hour); err != nil || !ok {
		t.Fatalf("ResetTriggerLock = %v, %v, want true", ok, err)
	}
	rec, err := s.GetTrigger(ctx, "p", "stream", "2026-03-10")
	if err != nil || rec == nil {
		t.Fatalf("GetTrigger = %v, %v", rec, err)
	}
	if rec.Status != types.TriggerStatusRunning || rec.FirstCompletedAt != "2026-03-10T12:00:00Z" {
		t.Errorf("row status/firstCompletedAt during the rerun = %q %q, want RUNNING 2026-03-10T12:00:00Z", rec.Status, rec.FirstCompletedAt)
	}

	if err := s.MarkTriggerCompleted(ctx, "p", "stream", "2026-03-10", rerun); err != nil {
		t.Fatalf("rerun MarkTriggerCompleted: %v", err)
	}
	rec, err = s.GetTrigger(ctx, "p", "stream", "2026-03-10")
	if err != nil || rec == nil {
		t.Fatalf("GetTrigger = %v, %v", rec, err)
	}
	if rec.Status != types.TriggerStatusCompleted || rec.CompletedAt != "2026-03-12T09:30:00Z" || rec.FirstCompletedAt != "2026-03-10T12:00:00Z" {
		t.Errorf("row status/completedAt/firstCompletedAt after the rerun = %q %q %q, want COMPLETED 2026-03-12T09:30:00Z 2026-03-10T12:00:00Z",
			rec.Status, rec.CompletedAt, rec.FirstCompletedAt)
	}
}

// TestMarkTriggerCompleted_NoRow: like SetTriggerStatus, a missing row is
// created COMPLETED with completedAt and firstCompletedAt and neither staleAt
// nor ttl.
func TestMarkTriggerCompleted_NoRow(t *testing.T) {
	ctx := context.Background()
	fake, _ := storetest.NewMem()
	s := storetest.NewStore(fake)

	if err := s.MarkTriggerCompleted(ctx, "p", "stream", "2026-03-10", time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)); err != nil {
		t.Fatalf("MarkTriggerCompleted: %v", err)
	}
	rec, err := s.GetTrigger(ctx, "p", "stream", "2026-03-10")
	if err != nil || rec == nil {
		t.Fatalf("GetTrigger = %v, %v, want the created row", rec, err)
	}
	if rec.Status != types.TriggerStatusCompleted || rec.CompletedAt != "2026-03-10T12:00:00Z" || rec.FirstCompletedAt != "2026-03-10T12:00:00Z" ||
		rec.StaleAt != 0 || rec.TTL != 0 {
		t.Errorf("row status/completedAt/firstCompletedAt/staleAt/ttl = %q %q %q %d %d, want COMPLETED 2026-03-10T12:00:00Z 2026-03-10T12:00:00Z 0 0",
			rec.Status, rec.CompletedAt, rec.FirstCompletedAt, rec.StaleAt, rec.TTL)
	}
}
