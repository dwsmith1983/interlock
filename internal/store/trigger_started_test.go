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

	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", at, "", 0); !errors.Is(err, store.ErrTriggerNotFound) {
		t.Fatalf("MarkTriggerStarted without a row = %v, want ErrTriggerNotFound", err)
	}
	if item := mem.Get("control", pk, sk); item != nil {
		t.Fatalf("a missing row was created: %v", item)
	}

	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: pk}, "SK": &ddbtypes.AttributeValueMemberS{Value: sk},
		"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning}, "ttl": &ddbtypes.AttributeValueMemberN{Value: "1"},
	})
	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", at, "", 0); err != nil {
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

	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", first, "run-1", 0); !errors.Is(err, store.ErrTriggerNotFound) {
		t.Fatalf("MarkTriggerStarted without a row = %v, want ErrTriggerNotFound", err)
	}
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: pk}, "SK": &ddbtypes.AttributeValueMemberS{Value: sk},
		"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
	})
	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", first, "run-1", 0); err != nil || launching() != "run-1" {
		t.Fatalf("first mark = %v, launching %q; want nil, run-1", err, launching())
	}
	err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", later, "run-1", 0)
	if !errors.Is(err, store.ErrLaunchInterrupted) || errors.Is(err, store.ErrTriggerNotFound) {
		t.Fatalf("second mark by the same run = %v, want ErrLaunchInterrupted", err)
	}
	if rec, _ := s.GetTrigger(ctx, "p", "cron", "2026-03-10"); rec == nil || rec.StartedAt != "2026-03-10T08:00:00Z" {
		t.Errorf("trigger row after the refused mark = %+v, want startedAt 2026-03-10T08:00:00Z", rec)
	}

	if err := s.ClearLaunching(ctx, "p", "cron", "2026-03-10", "run-0"); err != nil || launching() != "run-1" {
		t.Errorf("ClearLaunching for another run = %v, launching %q; want nil, run-1 kept", err, launching())
	}
	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", later, "run-1-r1", 0); err != nil || launching() != "run-1-r1" {
		t.Fatalf("mark by the next run = %v, launching %q; want nil, run-1-r1", err, launching())
	}
	if err := s.ClearLaunching(ctx, "p", "cron", "2026-03-10", "run-1-r1"); err != nil || launching() != "" {
		t.Errorf("ClearLaunching = %v, launching %q; want nil and no mark", err, launching())
	}
	if err := s.MarkTriggerStarted(ctx, "p", "cron", "2026-03-10", later, "run-1-r1", 0); err != nil {
		t.Errorf("mark after the clear = %v, want nil", err)
	}
}

// overdueRow returns a store holding a RUNNING trigger row for p/cron/2026-03-10,
// and a mark func that starts it at 08:00 plus the given hours.
func overdueRow(t *testing.T) (*store.Store, *storetest.Mem, func(hours int, run string, overdue time.Duration)) {
	t.Helper()
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")}, "SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK("cron", "2026-03-10")},
		"status": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
	})
	return s, mem, func(hours int, run string, overdue time.Duration) {
		at := time.Date(2026, 3, 10, 8+hours, 0, 0, 0, time.UTC)
		if err := s.MarkTriggerStarted(context.Background(), "p", "cron", "2026-03-10", at, run, overdue); err != nil {
			t.Fatalf("MarkTriggerStarted(%s, %q, %v): %v", at, run, overdue, err)
		}
	}
}

// assertOverdue checks the trigger row's startedAt and overdueAfter.
func assertOverdue(t *testing.T, s *store.Store, wantStarted string, wantOverdue int64) {
	t.Helper()
	rec, err := s.GetTrigger(context.Background(), "p", "cron", "2026-03-10")
	if err != nil || rec == nil {
		t.Fatalf("GetTrigger = %v, %v", rec, err)
	}
	if rec.StartedAt != wantStarted || rec.OverdueAfter != wantOverdue {
		t.Errorf("startedAt, overdueAfter = %q, %d; want %q, %d", rec.StartedAt, rec.OverdueAfter, wantStarted, wantOverdue)
	}
}

// TestMarkTriggerStarted_SetsOverdueAfter: the start stamps overdueAfter in
// seconds, with and without a launching mark.
func TestMarkTriggerStarted_SetsOverdueAfter(t *testing.T) {
	for _, run := range []string{"", "run-1"} {
		t.Run("launching="+run, func(t *testing.T) {
			s, _, mark := overdueRow(t)
			mark(0, run, 90*time.Minute)
			assertOverdue(t, s, "2026-03-10T08:00:00Z", 5400)
		})
	}
}

// TestMarkTriggerStarted_KeepsOverdueAfterWithoutSLA: a start with no overdue
// time adds none and keeps the one an earlier start stamped.
func TestMarkTriggerStarted_KeepsOverdueAfterWithoutSLA(t *testing.T) {
	for _, run := range []string{"", "run-1"} {
		t.Run("launching="+run, func(t *testing.T) {
			attempt := func(n string) string { // a new run ID per start, "" for the plain mark
				if run == "" {
					return ""
				}
				return run + n
			}
			s, mem, mark := overdueRow(t)
			mark(0, run, 0)
			if _, ok := mem.Get("control", types.PipelinePK("p"), types.TriggerSK("cron", "2026-03-10"))["overdueAfter"]; ok {
				t.Fatalf("a start without an overdue time wrote overdueAfter")
			}
			mark(0, attempt("-r1"), time.Hour)
			mark(1, attempt("-r2"), 0)
			assertOverdue(t, s, "2026-03-10T09:00:00Z", 3600)
		})
	}
}

// TestMarkTriggerStarted_RerunUpdatesOverdueAfter: a later start overwrites
// the overdue time with its own.
func TestMarkTriggerStarted_RerunUpdatesOverdueAfter(t *testing.T) {
	s, _, mark := overdueRow(t)
	mark(0, "run-1", time.Hour)
	mark(1, "run-1-r1", 2*time.Hour)
	assertOverdue(t, s, "2026-03-10T09:00:00Z", 7200)
}
