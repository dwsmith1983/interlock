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

// TestOpenProblem: the first open writes the row from the store's clock with
// count 1, no ttl and live = PROBLEM; a later open for the same completion keeps
// the row as it is, one for a newer completion replaces it, and one for an older
// completion (a late delivery) keeps the newer row. A delete removes the
// row only while its firstSeen is the one read, so a row replaced since then
// stays, and a deleted row is off the live index.
func TestOpenProblem(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 30, 9, 0, 0, 0, time.FixedZone("CET", 3600)) // 08:00 UTC
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	s.Now = func() time.Time { return now }
	if sk := types.ProblemSK("2026-11-30", "SLA_BREACH"); sk != "PROBLEM#2026-11-30#SLA_BREACH" {
		t.Errorf("ProblemSK = %q", sk)
	}

	p := store.Problem{PipelineID: "orders-daily", Schedule: "cron", Date: "2026-11-30", Type: "MANUAL_RERUN_REQUIRED", CompletedAt: "2026-11-30T07:00:00Z"}
	if err := s.OpenProblem(ctx, p); err != nil {
		t.Fatalf("OpenProblem: %v", err)
	}
	item := mem.Get("control", "PIPELINE#orders-daily", "PROBLEM#2026-11-30#MANUAL_RERUN_REQUIRED")
	if _, ok := item["ttl"]; ok || len(item) != 8 || liveOfRow(item) != types.LiveProblem {
		t.Errorf("row = %v, want PK, SK, schedule, firstSeen, lastSent, count, completedAt and live = PROBLEM, and no ttl", item)
	}

	reopen := func(completedAt, wantSeen string) store.Problem {
		t.Helper()
		now = now.Add(time.Hour)
		p.CompletedAt = completedAt
		if err := s.OpenProblem(ctx, p); err != nil {
			t.Fatalf("OpenProblem: %v", err)
		}
		got, err := s.ListOpenProblems(ctx)
		want := store.Problem{PipelineID: "orders-daily", Schedule: "cron", Date: "2026-11-30", Type: "MANUAL_RERUN_REQUIRED",
			FirstSeen: wantSeen, LastSent: wantSeen, CompletedAt: completedAt, Count: 1}
		if err != nil || len(got) != 1 || got[0] != want {
			t.Fatalf("after an open for %s = %+v, %v, want only %+v", completedAt, got, err, want)
		}
		return got[0]
	}
	read := reopen("2026-11-30T07:00:00Z", "2026-11-30T08:00:00Z")    // same completion: kept
	current := reopen("2026-11-30T08:30:00Z", "2026-11-30T10:00:00Z") // a rerun's completion: replaced
	p.CompletedAt = "2026-11-30T07:00:00Z"                            // the earlier completion, delivered late
	if err := s.OpenProblem(ctx, p); err != nil {
		t.Fatalf("OpenProblem: %v", err)
	}
	if got, err := s.ListOpenProblems(ctx); err != nil || len(got) != 1 || got[0] != current {
		t.Fatalf("after a late open for the earlier completion = %+v, %v, want only %+v", got, err, current)
	}

	sk := "PROBLEM#2026-11-30#MANUAL_RERUN_REQUIRED"
	if deleted, err := s.DeleteProblem(ctx, read); err != nil || deleted || mem.Get("control", "PIPELINE#orders-daily", sk) == nil {
		t.Fatalf("DeleteProblem(row read before the replace) = %v, %v, want the row kept", deleted, err)
	}
	if deleted, err := s.DeleteProblem(ctx, current); err != nil || !deleted || mem.Get("control", "PIPELINE#orders-daily", sk) != nil {
		t.Errorf("DeleteProblem(current row) = %v, %v, want the row gone", deleted, err)
	}
	if got, err := s.ListOpenProblems(ctx); err != nil || len(got) != 0 {
		t.Errorf("ListOpenProblems after the delete = %+v, %v, want none", got, err)
	}
}

// liveOfRow is item's live attribute, "" when absent.
func liveOfRow(item map[string]ddbtypes.AttributeValue) string {
	v, _ := item[types.LiveAttr].(*ddbtypes.AttributeValueMemberS)
	if v == nil {
		return ""
	}
	return v.Value
}

// TestProblemUpdates_KeepLive: a reminder mark and a stop set and cleared
// leave the row on the live index.
func TestProblemUpdates_KeepLive(t *testing.T) {
	ctx := context.Background()
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	s.Now = func() time.Time { return time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC) }
	p := store.Problem{PipelineID: "p", Schedule: "cron", Date: "2026-11-30", Type: "SLA_BREACH", FirstSeen: "2026-11-30T08:00:00Z", Count: 1}
	if err := s.OpenProblem(ctx, p); err != nil {
		t.Fatal(err)
	}
	for name, update := range map[string]func() error{
		"mark":    func() error { _, err := s.MarkReminderSent(ctx, p, time.Now()); return err },
		"stop":    func() error { return s.SetProblemStopped(ctx, p, "2026-11-30T08:10:00Z") },
		"restart": func() error { return s.SetProblemStopped(ctx, p, "") },
	} {
		if err := update(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if live := liveOfRow(mem.Get("control", "PIPELINE#p", types.ProblemSK(p.Date, p.Type))); live != types.LiveProblem {
			t.Errorf("after %s: live = %q, want %q", name, live, types.LiveProblem)
		}
	}
}

// TestListOpenProblems: the problems come from an eventually consistent Query of
// the live index, read to the last page. Rows of other kinds, and a PROBLEM#
// row without live, are not read; a row with live = PROBLEM and another SK is
// filtered out.
func TestListOpenProblems(t *testing.T) {
	ctx := context.Background()
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	mem.Put("control", storetest.ConfigRow("PIPELINE#a", "{}"))
	putTrigger(mem, "2026-11-30", types.TriggerStatusRunning, types.LiveRunning)
	for _, sk := range []string{types.SensorSK("PROBLEM#x"), types.ProblemSK("2026-11-28", "SLA_BREACH")} {
		mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr("PIPELINE#a"), "SK": sAttr(sk), "firstSeen": sAttr("x")})
	}
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr("PIPELINE#a"), "SK": sAttr("SENSOR#stray"), types.LiveAttr: sAttr(types.LiveProblem)})
	for _, p := range []store.Problem{
		{PipelineID: "a", Schedule: "cron", Date: "2026-11-30T05", Type: "SCHEDULE_MISSED"},
		{PipelineID: "b", Schedule: "stream", Date: "2026-11-29", Type: "RETRY_EXHAUSTED"},
	} {
		if err := s.OpenProblem(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	var pages []dynamodb.QueryInput
	memQuery := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if storetest.LiveValue(in) == types.LiveProblem {
			if pages = append(pages, *in); len(pages) > 3 { // a page that restarts at the first row never ends
				return nil, fmt.Errorf("page %d of 3 rows", len(pages))
			}
			in.Limit = aws.Int32(1)
		}
		return memQuery(ctx, in)
	}

	got, err := s.ListOpenProblems(ctx)
	if err != nil || len(got) != 2 || len(pages) != 3 {
		t.Fatalf("ListOpenProblems = %+v, %v over %d pages, want both problems over three", got, err, len(pages))
	}
	if got[0].PipelineID != "a" || got[0].Date != "2026-11-30T05" || got[0].Type != "SCHEDULE_MISSED" ||
		got[1].PipelineID != "b" || got[1].Schedule != "stream" || got[1].Count != 1 {
		t.Errorf("ListOpenProblems = %+v, want the two problems", got)
	}
	for i, q := range pages {
		if aws.ToBool(q.ConsistentRead) {
			t.Errorf("page %d = %+v, want an eventually consistent Query", i, q)
		}
	}
}

// TestMarkReminderSent: a mark sets lastSent and the read count plus one while
// firstSeen is the one read; a row opened at another time, or none, is left alone.
func TestMarkReminderSent(t *testing.T) {
	ctx := context.Background()
	fake, _ := storetest.NewMem()
	s := storetest.NewStore(fake)
	s.Now = func() time.Time { return time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC) }
	mark := func(p store.Problem, at time.Time, want bool) {
		t.Helper()
		if marked, err := s.MarkReminderSent(ctx, p, at); err != nil || marked != want {
			t.Fatalf("MarkReminderSent(%+v) = %v, %v, want %v", p, marked, err, want)
		}
	}
	p := store.Problem{PipelineID: "p", Schedule: "cron", Date: "2026-11-30", Type: "SCHEDULE_MISSED", FirstSeen: "2026-11-30T08:00:00Z", Count: 1}
	mark(p, time.Now(), false) // no row: none is written
	if err := s.OpenProblem(ctx, p); err != nil {
		t.Fatal(err)
	}
	mark(p, time.Date(2026, 11, 30, 9, 10, 0, 0, time.FixedZone("CET", 3600)), true) // 08:10 UTC
	mark(store.Problem{PipelineID: "p", Date: "2026-11-30", Type: "SCHEDULE_MISSED", FirstSeen: "2026-11-30T07:00:00Z"}, time.Now(), false)
	got, err := s.ListOpenProblems(ctx)
	want := store.Problem{PipelineID: "p", Schedule: "cron", Date: "2026-11-30", Type: "SCHEDULE_MISSED",
		FirstSeen: "2026-11-30T08:00:00Z", LastSent: "2026-11-30T08:10:00Z", Count: 2}
	if err != nil || len(got) != 1 || got[0] != want {
		t.Errorf("rows = %+v, %v, want only %+v", got, err, want)
	}
}

// TestProblem_Errors: DynamoDB errors come back wrapped.
func TestProblem_Errors(t *testing.T) {
	ctx, throttled := context.Background(), errors.New("throttled")
	s := storetest.NewStore(&storetest.FakeDynamo{
		PutItemFn: func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) { return nil, throttled },
		QueryFn:   func(context.Context, *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) { return nil, throttled },
		DeleteItemFn: func(context.Context, *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			return nil, throttled
		},
		UpdateItemFn: func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
			return nil, throttled
		},
	})
	_, queryErr := s.ListOpenProblems(ctx)
	_, deleteErr := s.DeleteProblem(ctx, store.Problem{PipelineID: "a", Date: "2026-11-30", Type: "SLA_BREACH"})
	_, markErr := s.MarkReminderSent(ctx, store.Problem{PipelineID: "a", Date: "2026-11-30", Type: "SLA_BREACH"}, time.Now())
	for name, err := range map[string]error{
		"open":  s.OpenProblem(ctx, store.Problem{PipelineID: "a", Date: "2026-11-30", Type: "SLA_BREACH"}),
		"query": queryErr, "delete": deleteErr, "mark": markErr,
		"stop":        s.SetProblemStopped(ctx, store.Problem{PipelineID: "a", Date: "2026-11-30", Type: "SLA_BREACH"}, "x"),
		"delete stop": s.DeleteReminderStop(ctx, "a", "2026-11-30", "SLA_BREACH"),
	} {
		if !errors.Is(err, throttled) {
			t.Errorf("%s: err = %v, want it to wrap %v", name, err, throttled)
		}
	}
}

// TestReminderStops: ListOpenProblems reads the STOP_REMINDERS# rows with one
// consistent Query per pipeline with open problems and matches each onto its
// problem, with its by and why; one with no problem is left out, and a failed
// read is returned.
// SetProblemStopped sets and clears stoppedAt while firstSeen is the one read,
// and DeleteReminderStop removes the breaker row.
func TestReminderStops(t *testing.T) {
	ctx := context.Background()
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	s.Now = func() time.Time { return time.Date(2026, 11, 30, 8, 0, 0, 0, time.UTC) }
	if sk := types.StopRemindersSK("2026-11-30", "SCHEDULE_MISSED"); sk != "STOP_REMINDERS#2026-11-30#SCHEDULE_MISSED" {
		t.Errorf("StopRemindersSK = %q", sk)
	}
	for _, p := range []store.Problem{
		{PipelineID: "a", Date: "2026-11-30", Type: "SCHEDULE_MISSED"},
		{PipelineID: "a", Date: "2026-12-01", Type: "RETRY_EXHAUSTED"}, // a second problem, read with a's one Query
		{PipelineID: "b", Date: "2026-11-30", Type: "SCHEDULE_MISSED"},
	} {
		p.Schedule = "cron"
		if err := s.OpenProblem(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	for _, kv := range [][]string{
		{"a", "SCHEDULE_MISSED", "by", "jsmith", "why", "feed retired"},
		{"b", "SLA_BREACH"},      // b's problem is another type
		{"c", "SCHEDULE_MISSED"}, // c has no problem
	} {
		item := map[string]ddbtypes.AttributeValue{"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(kv[0])},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.StopRemindersSK("2026-11-30", kv[1])}}
		for i := 2; i < len(kv); i += 2 {
			item[kv[i]] = &ddbtypes.AttributeValueMemberS{Value: kv[i+1]}
		}
		mem.Put("control", item)
	}
	list := func() []store.Problem {
		t.Helper()
		got, err := s.ListOpenProblems(ctx)
		if err != nil || len(got) != 3 || got[0].PipelineID != "a" || got[1].PipelineID != "a" || got[2].PipelineID != "b" {
			t.Fatalf("ListOpenProblems = %+v, %v, want a's two problems and b's only", got, err)
		}
		return got
	}
	var stopReads []string // each breaker Query's key value and ConsistentRead
	memQuery := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if storetest.LiveValue(in) == "" {
			stopReads = append(stopReads, fmt.Sprint(in.ExpressionAttributeValues[":pk"], aws.ToBool(in.ConsistentRead)))
			if len(stopReads) > 2 {
				return nil, errors.New("throttled")
			}
		}
		return memQuery(ctx, in)
	}
	got := list()
	if want := []string{fmt.Sprint(sAttr("PIPELINE#a"), true), fmt.Sprint(sAttr("PIPELINE#b"), true)}; !slices.Equal(stopReads, want) {
		t.Errorf("breaker Queries = %v, want one consistent Query for a and one for b", stopReads)
	}
	if _, err := s.ListOpenProblems(ctx); err == nil || !strings.Contains(err.Error(), "throttled") {
		t.Errorf("ListOpenProblems with a failed breaker read: err = %v, want throttled", err)
	}
	fake.QueryFn = memQuery
	if got[0].Stop == nil || *got[0].Stop != (store.ReminderStop{By: "jsmith", Why: "feed retired"}) || got[1].Stop != nil || got[2].Stop != nil {
		t.Fatalf("stops = %+v, %+v, %+v, want a's first with by and why and none for the others", got[0].Stop, got[1].Stop, got[2].Stop)
	}

	a, stale := got[0], got[0]
	stale.FirstSeen = "2026-11-30T07:00:00Z"
	for _, step := range []struct {
		p               store.Problem
		stoppedAt, want string
	}{
		{a, "2026-11-30T08:10:00Z", "2026-11-30T08:10:00Z"},
		{stale, "", "2026-11-30T08:10:00Z"}, // a row opened at another time is left alone
		{a, "", ""},
	} {
		if err := s.SetProblemStopped(ctx, step.p, step.stoppedAt); err != nil {
			t.Fatalf("SetProblemStopped(%q): %v", step.stoppedAt, err)
		}
		if got := list()[0].StoppedAt; got != step.want {
			t.Errorf("after SetProblemStopped(%q) with firstSeen %s: stoppedAt = %q, want %q", step.stoppedAt, step.p.FirstSeen, got, step.want)
		}
	}
	if item := mem.Get("control", "PIPELINE#a", "PROBLEM#2026-11-30#SCHEDULE_MISSED"); item["stoppedAt"] != nil {
		t.Errorf("row after the clear = %v, want no stoppedAt", item)
	}
	if err := s.SetProblemStopped(ctx, store.Problem{PipelineID: "z", Date: "2026-11-30", Type: "SCHEDULE_MISSED"}, "x"); err != nil ||
		mem.Get("control", "PIPELINE#z", "PROBLEM#2026-11-30#SCHEDULE_MISSED") != nil {
		t.Errorf("SetProblemStopped(no row) = %v, want nil and no row written", err)
	}

	if err := s.DeleteReminderStop(ctx, "a", "2026-11-30", "SCHEDULE_MISSED"); err != nil {
		t.Fatal(err)
	}
	if mem.Get("control", "PIPELINE#a", "STOP_REMINDERS#2026-11-30#SCHEDULE_MISSED") != nil ||
		mem.Get("control", "PIPELINE#b", "STOP_REMINDERS#2026-11-30#SLA_BREACH") == nil || list()[0].Stop != nil {
		t.Errorf("after DeleteReminderStop: want only a's breaker row gone")
	}
}

// TestReminderStops_Pages: a pipeline's breaker rows are read to the last page
// of its Query.
func TestReminderStops_Pages(t *testing.T) {
	ctx := context.Background()
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	for _, typ := range []string{"SCHEDULE_MISSED", "SLA_BREACH"} {
		if err := s.OpenProblem(ctx, store.Problem{PipelineID: "a", Schedule: "cron", Date: "2026-11-30", Type: typ}); err != nil {
			t.Fatal(err)
		}
		mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": sAttr("PIPELINE#a"), "SK": sAttr(types.StopRemindersSK("2026-11-30", typ))})
	}
	pages := 0
	memQuery := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if storetest.LiveValue(in) == "" {
			pages++
			if pages > 2 { // a page that restarts at the first row never ends
				return nil, fmt.Errorf("page %d of 2 rows", pages)
			}
			in.Limit = aws.Int32(1)
		}
		return memQuery(ctx, in)
	}

	got, err := s.ListOpenProblems(ctx)
	if err != nil || len(got) != 2 || got[0].Stop == nil || got[1].Stop == nil || pages != 2 {
		t.Fatalf("ListOpenProblems = %+v, %v over %d breaker pages, want both problems stopped over two", got, err, pages)
	}
}
