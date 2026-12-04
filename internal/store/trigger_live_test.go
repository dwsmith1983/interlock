package store_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// liveOf is the live attribute of the trigger row for liveDate, "" when the
// row or the attribute is missing.
func liveOf(mem *storetest.Mem) string {
	v, _ := mem.Get("control", types.PipelinePK("p"), types.TriggerSK("s", liveDate))[types.LiveAttr].(*ddbtypes.AttributeValueMemberS)
	if v == nil {
		return ""
	}
	return v.Value
}

// liveDate is the date of the trigger row the writer tests change.
const liveDate = "2026-03-01"

// putTrigger seeds the trigger row for date with status and, when live is
// set, the live attribute.
func putTrigger(mem *storetest.Mem, date, status, live string) {
	row := map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.TriggerSK("s", date)), "status": sAttr(status)}
	if live != "" {
		row[types.LiveAttr] = sAttr(live)
	}
	mem.Put("control", row)
}

// TestTriggerWriters_Live: every write that sets a trigger row's status puts
// the row on the live index when the status is RUNNING and takes it off for
// any other, so the watchdog's index Query sees exactly the running rows.
func TestTriggerWriters_Live(t *testing.T) {
	running, completed, failed := types.TriggerStatusRunning, types.TriggerStatusCompleted, types.TriggerStatusFailedFinal
	ctx := context.Background()
	// written drops a conditional writer's bool.
	written := func(_ bool, err error) error { return err }
	tests := []struct {
		name   string
		seed   string // the row's status before the write, with live = RUNNING when RUNNING; "" means no row
		write  func(*store.Store) error
		wantOn bool
	}{
		{"AcquireTriggerLock", "", func(s *store.Store) error { return written(s.AcquireTriggerLock(ctx, "p", "s", liveDate, time.Hour)) }, true},
		{"SetTriggerStatus RUNNING", completed, func(s *store.Store) error { return s.SetTriggerStatus(ctx, "p", "s", liveDate, running) }, true},
		{"SetTriggerStatus COMPLETED", running, func(s *store.Store) error { return s.SetTriggerStatus(ctx, "p", "s", liveDate, completed) }, false},
		{"SetTriggerStatus FAILED_FINAL", running, func(s *store.Store) error { return s.SetTriggerStatus(ctx, "p", "s", liveDate, failed) }, false},
		{"CreateTriggerIfAbsent RUNNING", "", func(s *store.Store) error { return written(s.CreateTriggerIfAbsent(ctx, "p", "s", liveDate, running)) }, true},
		{"CreateTriggerIfAbsent FAILED_FINAL", "", func(s *store.Store) error { return written(s.CreateTriggerIfAbsent(ctx, "p", "s", liveDate, failed)) }, false},
		{"ResetTriggerLock", completed, func(s *store.Store) error { return written(s.ResetTriggerLock(ctx, "p", "s", liveDate, time.Hour)) }, true},
		{"MarkTriggerCompleted", running, func(s *store.Store) error { return s.MarkTriggerCompleted(ctx, "p", "s", liveDate, time.Unix(0, 0)) }, false},
		{"FailTriggerUnlessCompleted", running, func(s *store.Store) error { return written(s.FailTriggerUnlessCompleted(ctx, "p", "s", liveDate)) }, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			s := storetest.NewStore(fake)
			if tt.seed != "" {
				live := ""
				if tt.seed == running {
					live = types.LiveRunning
				}
				putTrigger(mem, liveDate, tt.seed, live)
			}

			if err := tt.write(s); err != nil {
				t.Fatalf("write: %v", err)
			}

			want := ""
			if tt.wantOn {
				want = types.LiveRunning
			}
			got, err := s.ListRunningTriggers(ctx)
			if live := liveOf(mem); live != want || err != nil || (len(got) == 1) != tt.wantOn {
				t.Errorf("live = %q, running rows %v (err %v); want live %q, on the index %v", live, got, err, want, tt.wantOn)
			}
		})
	}
}

// TestTriggerLive_ResetThenUndo: a rerun that takes a COMPLETED date back
// puts the row on the index, and the undo that restores COMPLETED (a start
// that failed) takes it off again.
func TestTriggerLive_ResetThenUndo(t *testing.T) {
	ctx := context.Background()
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	putTrigger(mem, liveDate, types.TriggerStatusCompleted, "")

	if reset, err := s.ResetTriggerLock(ctx, "p", "s", liveDate, time.Hour); err != nil || !reset || liveOf(mem) != types.LiveRunning {
		t.Fatalf("reset = %v, %v, live %q; want true, nil, %q", reset, err, liveOf(mem), types.LiveRunning)
	}
	if err := s.SetTriggerStatus(ctx, "p", "s", liveDate, types.TriggerStatusCompleted); err != nil || liveOf(mem) != "" {
		t.Fatalf("undo = %v, live %q; want nil and no live", err, liveOf(mem))
	}
	if got, err := s.ListRunningTriggers(ctx); err != nil || len(got) != 0 {
		t.Errorf("running rows = %v, %v; want none", got, err)
	}
}

// TestListRunningTriggers_ReadsLiveIndex: the running rows come from one
// eventually consistent Query of the live index, read to the last page. A
// row left on the index with another status is filtered out, and a RUNNING
// row without live is not on the index, so it is not read.
func TestListRunningTriggers_ReadsLiveIndex(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, date := range []string{"2026-03-01", "2026-03-02", "2026-03-03"} {
		putTrigger(mem, date, types.TriggerStatusRunning, types.LiveRunning)
	}
	putTrigger(mem, "2026-03-04", types.TriggerStatusCompleted, types.LiveRunning)
	putTrigger(mem, "2026-03-05", types.TriggerStatusRunning, "")
	mem.Put("control", storetest.ConfigRow(types.PipelinePK("p"), "{}"))
	var queries []dynamodb.QueryInput
	memQuery := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		queries = append(queries, *in)
		if len(queries) > 4 { // a page that restarts at the first row never ends
			return nil, fmt.Errorf("page %d of 4 rows", len(queries))
		}
		in.Limit = aws.Int32(1)
		return memQuery(ctx, in)
	}

	got, err := storetest.NewStore(fake).ListRunningTriggers(context.Background())
	if err != nil {
		t.Fatalf("ListRunningTriggers: %v", err)
	}
	var dates []string
	for _, r := range got {
		dates = append(dates, r.SK)
	}
	want := []string{types.TriggerSK("s", "2026-03-01"), types.TriggerSK("s", "2026-03-02"), types.TriggerSK("s", "2026-03-03")}
	if !slices.Equal(dates, want) {
		t.Errorf("running rows = %v, want %v", dates, want)
	}
	for i, q := range queries {
		if aws.ToString(q.IndexName) != types.LiveIndex || aws.ToBool(q.ConsistentRead) {
			t.Errorf("query %d = %+v, want an eventually consistent Query on the live index", i, q)
		}
	}
	if len(queries) != 4 {
		t.Errorf("queries = %d, want 4 pages of one row", len(queries))
	}
}
