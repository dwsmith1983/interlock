package store_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// badRows is each BadRunRowError joined in err, failing the test on any other
// error in it.
func badRows(t *testing.T, err error) []*store.BadRunRowError {
	t.Helper()
	joined, ok := err.(interface{ Unwrap() []error }) //nolint:errorlint // the joined list itself is under test
	if !ok {
		t.Fatalf("err = %v, want a joined error", err)
	}
	var out []*store.BadRunRowError
	for _, e := range joined.Unwrap() {
		var bad *store.BadRunRowError
		if !errors.As(e, &bad) {
			t.Fatalf("error %v is not a BadRunRowError", e)
		}
		out = append(out, bad)
	}
	return out
}

// TestListRuns_BadRows: ListRuns reads past every bad row and names each one,
// with its pipeline, key and a reason that holds no stored value, and
// returns no runs.
func TestListRuns_BadRows(t *testing.T) {
	tests := []struct {
		name string
		rows map[string]ddbtypes.AttributeValue // key, then its cutoffAt
		want map[string]string                  // key, then reason
	}{
		{"one bad row", map[string]ddbtypes.AttributeValue{"2026-03-10x": nil},
			map[string]string{"2026-03-10x": "the key is not YYYY-MM-DD or YYYY-MM-DDThh"}},
		{"two bad rows", map[string]ddbtypes.AttributeValue{"2026-03-10x": nil, "2026-03-11": sAttr("tomorrow")},
			map[string]string{"2026-03-10x": "the key is not YYYY-MM-DD or YYYY-MM-DDThh", "2026-03-11": "cutoffAt is not RFC3339"}},
		{"next to good rows", map[string]ddbtypes.AttributeValue{"2026-03-09": nil, "2026-03-10": &ddbtypes.AttributeValueMemberBOOL{Value: true},
			"2026-03-11": sAttr("2026-03-12T07:00:00Z")}, map[string]string{"2026-03-10": "an attribute has the wrong type"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			for key, cutoff := range tt.rows {
				item := map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK(key))}
				if cutoff != nil {
					item["cutoffAt"] = cutoff
				}
				mem.Put("control", item)
			}

			runs, err := storetest.NewStore(fake).ListRuns(context.Background(), "p", "2026-03-09", "2026-03-11")

			if runs != nil {
				t.Errorf("runs = %v, want none", runs)
			}
			got := map[string]string{}
			for _, bad := range badRows(t, err) {
				if bad.PipelineID != "p" {
					t.Errorf("bad row %+v, want pipeline p", bad)
				}
				got[bad.RunKey] = bad.Reason
			}
			for key, reason := range tt.want {
				if got[key] != reason || !strings.Contains(err.Error(), `run row "`+key+`" for "p": `+reason) {
					t.Errorf("err = %v, want %q named with %q", err, key, reason)
				}
			}
			if len(got) != len(tt.want) {
				t.Errorf("bad rows = %v, want %v", got, tt.want)
			}
		})
	}
}

// TestListRuns_StoreFailure: a failed Query is a plain error, not a
// BadRunRowError.
func TestListRuns_StoreFailure(t *testing.T) {
	fake := &storetest.FakeDynamo{QueryFn: func(context.Context, *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		return nil, errors.New("query failed")
	}}

	runs, err := storetest.NewStore(fake).ListRuns(context.Background(), "p", "2026-03-09", "2026-03-11")

	var bad *store.BadRunRowError
	if runs != nil || err == nil || !strings.Contains(err.Error(), "query failed") || errors.As(err, &bad) {
		t.Fatalf("ListRuns = %v, %v; want the query error and no BadRunRowError", runs, err)
	}
}

// TestListRuns_GarbageKey: a long key with # and control bytes is cut to 64
// bytes and quoted in the error.
func TestListRuns_GarbageKey(t *testing.T) {
	fake, mem := storetest.NewMem()
	key := "2026-03-10" + strings.Repeat("#\"\n", 40)
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK(key))})

	_, err := storetest.NewStore(fake).ListRuns(context.Background(), "p", "2026-03-09", "2026-03-11")

	if bad := badRows(t, err); len(bad) != 1 || bad[0].RunKey != key {
		t.Fatalf("bad rows = %+v, want the one row with its key as stored", bad)
	}
	want := "run row " + strconv.Quote(key[:64]) + `... for "p"`
	if !strings.Contains(err.Error(), want) || slices.Contains([]byte(err.Error()), '\n') {
		t.Errorf("err = %q, want %q and no raw newline", err, want)
	}
}

// pagedStore reads one row per Query page, and fails every Query after the
// first failAfter (0 for none).
func pagedStore(fake *storetest.FakeDynamo, failAfter int) *store.Store {
	query, calls := fake.QueryFn, 0
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		calls++
		if failAfter > 0 && calls > failAfter {
			return nil, errors.New("query failed")
		}
		in.Limit = aws.Int32(1)
		return query(ctx, in)
	}
	return storetest.NewStore(fake)
}

// TestListRuns_Pages: bad rows on different pages are all named, in SK order,
// and a Query that fails after a page with a bad row gives the query error
// alone.
func TestListRuns_Pages(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, key := range []string{"2026-03-09x", "2026-03-10", "2026-03-11x"} {
		mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK(key))})
	}

	_, err := pagedStore(fake, 0).ListRuns(context.Background(), "p", "2026-03-09", "2026-03-11")

	var keys []string
	for _, bad := range badRows(t, err) {
		keys = append(keys, bad.RunKey)
	}
	if want := []string{"2026-03-09x", "2026-03-11x"}; !slices.Equal(keys, want) {
		t.Errorf("bad rows = %v, want %v", keys, want)
	}

	fake, mem = storetest.NewMem()
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK("2026-03-09x"))})
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK("2026-03-10"))})

	runs, err := pagedStore(fake, 1).ListRuns(context.Background(), "p", "2026-03-09", "2026-03-11")

	var bad *store.BadRunRowError
	if runs != nil || err == nil || errors.As(err, &bad) || err.Error() != `query runs for "p": query failed` {
		t.Errorf("ListRuns = %v, %v; want only the query error", runs, err)
	}
}

// TestListRuns_LongTime: a 200 KB cutoffAt stays out of the error.
func TestListRuns_LongTime(t *testing.T) {
	fake, mem := storetest.NewMem()
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK("2026-03-10")),
		"cutoffAt": sAttr(strings.Repeat("x", 200<<10))})

	_, err := storetest.NewStore(fake).ListRuns(context.Background(), "p", "2026-03-09", "2026-03-11")

	if bad := badRows(t, err); len(bad) != 1 || len(err.Error()) > 128 || strings.Contains(err.Error(), "xxxx") {
		t.Errorf("err = %.200q (%d bytes), want the bad row named in at most 128 bytes without the value", err, len(err.Error()))
	}
}
