package store_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestMarkSensorInvalid: the marker for a rule key and defect is written once
// and holds until its ttl passes, whether or not DynamoDB has deleted it yet.
// Another defect of the same rule has a marker of its own, and a cleared
// marker can be written again.
func TestMarkSensorInvalid(t *testing.T) {
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	ctx, ttl := context.Background(), 24*time.Hour
	t0 := time.Date(2026, 3, 10, 6, 0, 0, 0, time.UTC)
	mark := func(code string, now time.Time) bool {
		t.Helper()
		won, err := s.MarkSensorInvalid(ctx, "p", "upstream", code, now, ttl)
		if err != nil {
			t.Fatalf("MarkSensorInvalid(%s, %s): %v", code, now, err)
		}
		return won
	}

	steps := []struct {
		name string
		code string
		at   time.Time
		want bool
	}{
		{"first", "missing-date", t0, true},
		{"unexpired", "missing-date", t0.Add(ttl - time.Second), false},
		{"other defect", "bad-hour", t0.Add(time.Hour), true},
		{"expired, not yet deleted", "missing-date", t0.Add(ttl + time.Second), true},
		{"unexpired again", "missing-date", t0.Add(ttl + time.Hour), false},
	}
	for _, st := range steps {
		if got := mark(st.code, st.at); got != st.want {
			t.Fatalf("%s: marked = %v, want %v", st.name, got, st.want)
		}
	}
	row := mem.Get("control", types.PipelinePK("p"), "SENSOR_INVALID#upstream#missing-date")
	want := strconv.FormatInt(t0.Add(ttl+time.Second).Add(ttl).Unix(), 10)
	if v, ok := row["ttl"].(*ddbtypes.AttributeValueMemberN); !ok || v.Value != want {
		t.Fatalf("marker ttl = %v, want %s", row["ttl"], want)
	}

	if err := s.ClearSensorInvalid(ctx, "p", "upstream", "missing-date"); err != nil {
		t.Fatalf("ClearSensorInvalid: %v", err)
	}
	if !mark("missing-date", t0.Add(ttl+2*time.Hour)) {
		t.Fatal("after clear: marked = false, want true")
	}
	if mark("bad-hour", t0.Add(2*time.Hour)) {
		t.Fatal("bad-hour after clearing missing-date: marked = true, want false")
	}
}

// TestMarkSensorInvalid_PutFails: a failed put other than a lost condition is
// returned, with no marker claimed.
func TestMarkSensorInvalid_PutFails(t *testing.T) {
	fake, _ := storetest.NewMem()
	fake.PutItemFn = func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		return nil, errors.New("throttled")
	}
	won, err := storetest.NewStore(fake).MarkSensorInvalid(context.Background(), "p", "upstream", "bad-date", time.Date(2026, 3, 10, 6, 0, 0, 0, time.UTC), time.Hour)
	if won || err == nil {
		t.Fatalf("MarkSensorInvalid = %v, %v; want false and an error", won, err)
	}
}
