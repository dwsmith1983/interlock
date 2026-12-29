package store_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestListRuns pins the RUN# range query: both bounds inclusive, hourly
// keys on the last day included, other row types and pipelines left out,
// SK order kept across pages. Rows written by hand have no times.
func TestListRuns(t *testing.T) {
	fake, mem := storetest.NewMem()
	row := func(pipeline, sk string) {
		mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK(pipeline)), "SK": sAttr(sk),
			"ttl": &ddbtypes.AttributeValueMemberN{Value: "1775692800"}})
	}
	for _, key := range []string{"2026-03-09", "2026-03-10", "2026-03-10T05", "2026-03-12"} {
		row("p", types.RunSK(key))
	}
	row("p", types.SensorSK("upstream"))
	row("p", types.TriggerSK("stream", "2026-03-10"))
	row("q", types.RunSK("2026-03-11"))
	// One row per page, so every multi-row result crosses a page boundary.
	var reads []bool // the ConsistentRead of each Query
	query := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		reads, in.Limit = append(reads, aws.ToBool(in.ConsistentRead)), aws.Int32(1)
		return query(ctx, in)
	}
	s := storetest.NewStore(fake)

	tests := []struct {
		name, from, to string
		want           []string
	}{
		{"one day with its hourly key", "2026-03-10", "2026-03-10", []string{"2026-03-10", "2026-03-10T05"}},
		{"whole month in order", "2026-03-01", "2026-03-31", []string{"2026-03-09", "2026-03-10", "2026-03-10T05", "2026-03-12"}},
		{"no rows in range", "2026-04-01", "2026-04-30", nil},
		{"other pipeline's day", "2026-03-11", "2026-03-11", nil},
	}
	for _, tt := range tests {
		for consistent, list := range map[bool]func(context.Context, string, string, string) ([]types.RunRecord, error){false: s.ListRuns, true: s.ListRunsConsistent} {
			t.Run(fmt.Sprintf("%s, consistent %t", tt.name, consistent), func(t *testing.T) {
				reads = nil
				got, err := list(context.Background(), "p", tt.from, tt.to)
				if err != nil || slices.Contains(reads, !consistent) {
					t.Fatalf("ListRuns: %v, ConsistentRead %v, want %t", err, reads, consistent)
				}
				var keys []string
				for _, r := range got {
					keys = append(keys, r.RunKey)
					if r != (types.RunRecord{RunKey: r.RunKey}) {
						t.Errorf("hand-written row %s = %+v, want no times", r.RunKey, r)
					}
				}
				if !slices.Equal(keys, tt.want) {
					t.Fatalf("ListRuns(%s, %s) keys = %v, want %v", tt.from, tt.to, keys, tt.want)
				}
			})
		}
	}
}

// TestGetRun: a row written by WriteRun reads back, only the pipeline's own
// row for the exact key counts, a row that does not read is a
// *BadRunRowError, every read is strongly consistent, and a failed read is an
// error naming the run.
func TestGetRun(t *testing.T) {
	fake, mem := storetest.NewMem()
	consistent, get := true, fake.GetItemFn
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		consistent = consistent && aws.ToBool(in.ConsistentRead)
		return get(ctx, in)
	}
	s, ctx := storetest.NewStore(fake), context.Background()
	breach := at("2026-03-11T09:00:00Z")
	written := types.RunRecord{RunKey: "2026-03-10", CutoffAt: at("2026-03-11T07:00:00Z"), SLABreachAt: &breach, ScheduledFrom: "0123456789abcdef"}
	if err := s.WriteRun(ctx, "p", written); err != nil {
		t.Fatalf("WriteRun: %v", err)
	}
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK("2026-03-12")),
		"slaBreachAt": sAttr("ten")})
	for _, tt := range []struct {
		pipeline, key string
		want          *types.RunRecord
	}{{"p", "2026-03-10", &written}, {"p", "2026-03-10T05", nil}, {"q", "2026-03-10", nil}} {
		got, err := s.GetRun(ctx, tt.pipeline, tt.key)
		if err != nil || (got == nil) != (tt.want == nil) || (got != nil && !runsEqual(*got, *tt.want)) {
			t.Errorf("GetRun(%s, %s) = %+v, %v, want %+v", tt.pipeline, tt.key, got, err, tt.want)
		}
	}
	var bad *store.BadRunRowError
	if got, err := s.GetRun(ctx, "p", "2026-03-12"); got != nil || !errors.As(err, &bad) || bad.Reason != "slaBreachAt is not RFC3339" {
		t.Errorf("bad row: GetRun = %+v, %v, want a BadRunRowError for slaBreachAt", got, err)
	}
	if !consistent {
		t.Error("want strongly consistent reads")
	}

	throttled := errors.New("throttled")
	fake.GetItemFn = func(context.Context, *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) { return nil, throttled }
	if got, err := s.GetRun(ctx, "p", "2026-03-10"); got != nil || !errors.Is(err, throttled) || errors.As(err, &bad) ||
		!strings.Contains(err.Error(), `"2026-03-10" for "p"`) {
		t.Errorf("failed read: GetRun = %+v, %v, want an error naming the run", got, err)
	}
}

// TestWriteRun: a RUN# row round trip with times stored as whole UTC
// seconds, nil SLA times left out, an overwrite with fewer times, and
// DeleteRun removing the row.
func TestWriteRun(t *testing.T) {
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	ctx := context.Background()
	tokyo, err := time.LoadLocation("Asia/Tokyo")
	if err != nil {
		t.Fatal(err)
	}
	breach, warn := at("2026-03-11T09:00:00Z"), at("2026-03-11T08:15:00Z")
	full := types.RunRecord{
		RunKey: "2026-03-10", StartBy: time.Date(2026, 3, 10, 15, 30, 0, 500, tokyo), CutoffAt: at("2026-03-11T07:00:00Z"),
		SLAWarningAt: &warn, SLABreachAt: &breach, ScheduledFrom: "0123456789abcdef",
	}
	if err := s.WriteRun(ctx, "p", full); err != nil {
		t.Fatalf("WriteRun: %v", err)
	}
	item := mem.Get("control", types.PipelinePK("p"), types.RunSK("2026-03-10"))
	wantAttrs := map[string]string{
		"startBy": "2026-03-10T06:30:00Z", "cutoffAt": "2026-03-11T07:00:00Z",
		"slaWarningAt": "2026-03-11T08:15:00Z", "slaBreachAt": "2026-03-11T09:00:00Z", "scheduledFrom": "0123456789abcdef",
	}
	for name, want := range wantAttrs {
		if got := strAttr(t, item[name], name); got != want {
			t.Errorf("%s = %q, want %q", name, got, want)
		}
	}
	got, err := s.ListRuns(ctx, "p", "2026-03-10", "2026-03-10")
	if err != nil {
		t.Fatalf("ListRuns: %v", err)
	}
	full.StartBy = at("2026-03-10T06:30:00Z")
	if len(got) != 1 || !runsEqual(got[0], full) || got[0].StartBy.Location() != time.UTC {
		t.Fatalf("ListRuns = %+v, want %+v in UTC", got, full)
	}

	fewer := types.RunRecord{RunKey: "2026-03-10", StartBy: at("2026-03-10T06:30:00Z"), CutoffAt: at("2026-03-10T23:00:00Z")}
	if err := s.WriteRun(ctx, "p", fewer); err != nil {
		t.Fatalf("WriteRun again: %v", err)
	}
	item = mem.Get("control", types.PipelinePK("p"), types.RunSK("2026-03-10"))
	for _, name := range []string{"slaWarningAt", "slaBreachAt", "scheduledFrom"} {
		if v, ok := item[name]; ok {
			t.Errorf("stale %s left after the overwrite: %v", name, v)
		}
	}
	if got, want := numAttr(t, item["ttl"], "ttl"), ttlAfter(fewer.CutoffAt); got != want {
		t.Errorf("ttl after the overwrite = %s, want %s (new cutoff + 30 days)", got, want)
	}

	if err := s.DeleteRun(ctx, "p", "2026-03-10"); err != nil {
		t.Fatalf("DeleteRun: %v", err)
	}
	if item := mem.Get("control", types.PipelinePK("p"), types.RunSK("2026-03-10")); item != nil {
		t.Errorf("row left after DeleteRun: %v", item)
	}
}

// TestWriteRun_TTL: the ttl is 30 days after the latest of the run key's own
// instant and the run's times.
func TestWriteRun_TTL(t *testing.T) {
	breach := at("2026-03-11T09:00:00Z")
	tests := []struct {
		name string
		rec  types.RunRecord
		want time.Time
	}{
		{"latest time", types.RunRecord{RunKey: "2026-03-10", CutoffAt: at("2026-03-11T07:00:00Z"), SLABreachAt: &breach}, breach},
		{"daily key, no times", types.RunRecord{RunKey: "2026-03-10"}, at("2026-03-10T00:00:00Z")},
		{"hourly key, no times", types.RunRecord{RunKey: "2026-03-10T05"}, at("2026-03-10T05:00:00Z")},
		{"time before the key", types.RunRecord{RunKey: "2026-03-10T05", StartBy: at("2026-03-10T04:00:00Z")}, at("2026-03-10T05:00:00Z")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			if err := storetest.NewStore(fake).WriteRun(context.Background(), "p", tt.rec); err != nil {
				t.Fatalf("WriteRun: %v", err)
			}
			item := mem.Get("control", types.PipelinePK("p"), types.RunSK(tt.rec.RunKey))
			if got, want := numAttr(t, item["ttl"], "ttl"), ttlAfter(tt.want); got != want {
				t.Errorf("ttl = %s, want %s", got, want)
			}
		})
	}
}

// TestRunRowErrors: a bad run key and failed writes and deletes name the
// pipeline and the key.
func TestRunRowErrors(t *testing.T) {
	storeErr := errors.New("throttled")
	fake := &storetest.FakeDynamo{
		PutItemFn: func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
			return nil, storeErr
		},
		DeleteItemFn: func(context.Context, *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			return nil, storeErr
		},
	}
	s := storetest.NewStore(fake)
	healthy := storetest.NewStore(&storetest.FakeDynamo{})
	ctx := context.Background()
	tests := []struct {
		name, key string
		err       error
	}{
		{"invalid run key", "2026-3-10", healthy.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-3-10"})},
		{"one-digit hour", "2026-03-10T7", healthy.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-03-10T7"})},
		{"hour 24", "2026-03-10T24", healthy.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-03-10T24"})},
		{"no such date", "2026-02-30", healthy.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-02-30"})},
		{"trailing text", "2026-03-10x", healthy.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-03-10x"})},
		{"one-digit hour, trailing text", "2026-03-10T7x", healthy.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-03-10T7x"})},
		{"lowercase t", "2026-03-10t05", healthy.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-03-10t05"})},
		{"no hour", "2026-03-10T", healthy.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-03-10T"})},
		{"empty key", `""`, healthy.WriteRun(ctx, "p", types.RunRecord{})},
		{"write fails", "2026-03-10", s.WriteRun(ctx, "p", types.RunRecord{RunKey: "2026-03-10"})},
		{"delete fails", "2026-03-10", s.DeleteRun(ctx, "p", "2026-03-10")},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.err == nil {
				t.Fatal("want an error")
			}
			for _, want := range []string{`"p"`, tt.key} {
				if !strings.Contains(tt.err.Error(), want) {
					t.Errorf("error %q does not name %s", tt.err, want)
				}
			}
		})
	}
}

func at(s string) time.Time {
	v, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return v
}

func ttlAfter(t time.Time) string { return fmt.Sprint(t.Add(30 * 24 * time.Hour).Unix()) }

func runsEqual(a, b types.RunRecord) bool {
	ptrEqual := func(x, y *time.Time) bool { return (x == nil) == (y == nil) && (x == nil || x.Equal(*y)) }
	return a.RunKey == b.RunKey && a.StartBy.Equal(b.StartBy) && a.CutoffAt.Equal(b.CutoffAt) &&
		ptrEqual(a.SLAWarningAt, b.SLAWarningAt) && ptrEqual(a.SLABreachAt, b.SLABreachAt) && a.ScheduledFrom == b.ScheduledFrom
}

// TestListRuns_BadTime: one row with a time that is not RFC3339 fails the
// whole call, with an error naming the pipeline, key and attribute.
func TestListRuns_BadTime(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, key := range []string{"2026-03-09", "2026-03-10", "2026-03-11"} {
		cutoff := "2026-03-12T07:00:00Z"
		if key == "2026-03-10" {
			cutoff = "tomorrow"
		}
		mem.Put("control", map[string]ddbtypes.AttributeValue{
			"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK(key)), "cutoffAt": sAttr(cutoff),
		})
	}
	runs, err := storetest.NewStore(fake).ListRuns(context.Background(), "p", "2026-03-09", "2026-03-11")
	if err == nil || runs != nil {
		t.Fatalf("ListRuns = %v, %v; want no runs and an error for the unparseable cutoffAt", runs, err)
	}
	var bad *store.BadRunRowError
	if !errors.As(err, &bad) || bad.Reason != "cutoffAt is not RFC3339" {
		t.Errorf("error %q is not a BadRunRowError for cutoffAt", err)
	}
	for _, want := range []string{`"p"`, "2026-03-10", "cutoffAt"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %s", err, want)
		}
	}
}

// TestListRuns_BadKey: a RUN# row whose key is not YYYY-MM-DD or
// YYYY-MM-DDThh fails the call, with an error naming the pipeline and key.
func TestListRuns_BadKey(t *testing.T) {
	for _, key := range []string{"2026-3-10", "2026-02-30", "2026-03-10x", "2026-03-10T5", "2026-03-10T24", "2026-03-10T05x",
		"2026-03-10T7x", "2026-03-10t05", "2026-03-10T", "tomorrow", ""} {
		t.Run(key, func(t *testing.T) {
			fake, mem := storetest.NewMem()
			mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr(types.PipelinePK("p")), "SK": sAttr(types.RunSK(key))})

			runs, err := storetest.NewStore(fake).ListRuns(context.Background(), "p", "", "zzzz")

			if err == nil || runs != nil || !strings.Contains(err.Error(), `"p"`) || !strings.Contains(err.Error(), `"`+key+`"`) {
				t.Fatalf("ListRuns = %v, %v; want no runs and an error naming p and %q", runs, err, key)
			}
		})
	}
}
