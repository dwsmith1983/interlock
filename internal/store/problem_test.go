package store_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestOpenProblem: the first open writes the row from the store's clock with
// count 1 and no ttl; a later open for the same completion keeps the row as it
// is, one for another completion replaces it. A delete removes the row only while
// its firstSeen is the one read, so a row replaced since then stays.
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
	if _, ok := item["ttl"]; ok || len(item) != 7 {
		t.Errorf("row = %v, want PK, SK, schedule, firstSeen, lastSent, count and completedAt, and no ttl", item)
	}

	reopen := func(completedAt, wantSeen string) store.Problem {
		t.Helper()
		now = now.Add(time.Hour)
		p.CompletedAt = completedAt
		if err := s.OpenProblem(ctx, p); err != nil {
			t.Fatalf("OpenProblem: %v", err)
		}
		got, err := s.ScanProblems(ctx)
		want := store.Problem{PipelineID: "orders-daily", Schedule: "cron", Date: "2026-11-30", Type: "MANUAL_RERUN_REQUIRED",
			FirstSeen: wantSeen, LastSent: wantSeen, CompletedAt: completedAt, Count: 1}
		if err != nil || len(got) != 1 || got[0] != want {
			t.Fatalf("after an open for %s = %+v, %v, want only %+v", completedAt, got, err, want)
		}
		return got[0]
	}
	read := reopen("2026-11-30T07:00:00Z", "2026-11-30T08:00:00Z")    // same completion: kept
	current := reopen("2026-11-30T08:30:00Z", "2026-11-30T10:00:00Z") // a rerun's completion: replaced

	sk := "PROBLEM#2026-11-30#MANUAL_RERUN_REQUIRED"
	if deleted, err := s.DeleteProblem(ctx, read); err != nil || deleted || mem.Get("control", "PIPELINE#orders-daily", sk) == nil {
		t.Fatalf("DeleteProblem(row read before the replace) = %v, %v, want the row kept", deleted, err)
	}
	if deleted, err := s.DeleteProblem(ctx, current); err != nil || !deleted || mem.Get("control", "PIPELINE#orders-daily", sk) != nil {
		t.Errorf("DeleteProblem(current row) = %v, %v, want the row gone", deleted, err)
	}
}

// TestScanProblems: only PROBLEM# rows come back, across pages.
func TestScanProblems(t *testing.T) {
	ctx := context.Background()
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	for _, sk := range []string{types.ConfigSK, types.TriggerSK("cron", "2026-11-30"), types.SensorSK("PROBLEM#x")} {
		mem.Put("control", map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: "PIPELINE#a"}, "SK": &ddbtypes.AttributeValueMemberS{Value: sk}})
	}
	for _, p := range []store.Problem{
		{PipelineID: "a", Schedule: "cron", Date: "2026-11-30T05", Type: "SCHEDULE_MISSED"},
		{PipelineID: "b", Schedule: "stream", Date: "2026-11-29", Type: "RETRY_EXHAUSTED"},
	} {
		if err := s.OpenProblem(ctx, p); err != nil {
			t.Fatal(err)
		}
	}

	// Two pages: the second scan starts at the first page's last key.
	var starts []map[string]ddbtypes.AttributeValue
	last := map[string]ddbtypes.AttributeValue{"PK": &ddbtypes.AttributeValueMemberS{Value: "PIPELINE#a"}}
	paged := storetest.NewStore(&storetest.FakeDynamo{ScanFn: func(_ context.Context, in *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
		starts = append(starts, in.ExclusiveStartKey)
		out, err := fake.Scan(ctx, in)
		if err != nil {
			return nil, err
		}
		if len(starts) > 1 {
			return &dynamodb.ScanOutput{Items: out.Items[1:]}, nil
		}
		return &dynamodb.ScanOutput{Items: out.Items[:1], LastEvaluatedKey: last}, nil
	}})
	got, err := paged.ScanProblems(ctx)
	if err != nil || len(got) != 2 || len(starts) != 2 || starts[0] != nil || starts[1]["PK"] != last["PK"] {
		t.Fatalf("ScanProblems = %+v, %v with starts %v, want both problems over two scans", got, err, starts)
	}
	if got[0].PipelineID != "a" || got[0].Date != "2026-11-30T05" || got[0].Type != "SCHEDULE_MISSED" ||
		got[1].PipelineID != "b" || got[1].Schedule != "stream" || got[1].Count != 1 {
		t.Errorf("ScanProblems = %+v, want the two problems", got)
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
	got, err := s.ScanProblems(ctx)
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
		ScanFn:    func(context.Context, *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) { return nil, throttled },
		DeleteItemFn: func(context.Context, *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
			return nil, throttled
		},
		UpdateItemFn: func(context.Context, *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
			return nil, throttled
		},
	})
	_, scanErr := s.ScanProblems(ctx)
	_, deleteErr := s.DeleteProblem(ctx, store.Problem{PipelineID: "a", Date: "2026-11-30", Type: "SLA_BREACH"})
	_, markErr := s.MarkReminderSent(ctx, store.Problem{PipelineID: "a", Date: "2026-11-30", Type: "SLA_BREACH"}, time.Now())
	for name, err := range map[string]error{
		"open": s.OpenProblem(ctx, store.Problem{PipelineID: "a", Date: "2026-11-30", Type: "SLA_BREACH"}),
		"scan": scanErr, "delete": deleteErr, "mark": markErr,
		"stop":        s.SetProblemStopped(ctx, store.Problem{PipelineID: "a", Date: "2026-11-30", Type: "SLA_BREACH"}, "x"),
		"delete stop": s.DeleteReminderStop(ctx, "a", "2026-11-30", "SLA_BREACH"),
	} {
		if !errors.Is(err, throttled) {
			t.Errorf("%s: err = %v, want it to wrap %v", name, err, throttled)
		}
	}
}

// TestReminderStops: ScanProblems matches each STOP_REMINDERS# row onto its
// problem, with its by and why, and leaves out one with no problem.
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
	for _, id := range []string{"a", "b"} {
		if err := s.OpenProblem(ctx, store.Problem{PipelineID: id, Schedule: "cron", Date: "2026-11-30", Type: "SCHEDULE_MISSED"}); err != nil {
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
	scan := func() []store.Problem {
		t.Helper()
		got, err := s.ScanProblems(ctx)
		if err != nil || len(got) != 2 || got[0].PipelineID != "a" || got[1].PipelineID != "b" {
			t.Fatalf("ScanProblems = %+v, %v, want a's and b's problems only", got, err)
		}
		return got
	}
	got := scan()
	if got[0].Stop == nil || *got[0].Stop != (store.ReminderStop{By: "jsmith", Why: "feed retired"}) || got[1].Stop != nil {
		t.Fatalf("stops = %+v, %+v, want a's with by and why and none for b", got[0].Stop, got[1].Stop)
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
		if got := scan()[0].StoppedAt; got != step.want {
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
		mem.Get("control", "PIPELINE#b", "STOP_REMINDERS#2026-11-30#SLA_BREACH") == nil || scan()[0].Stop != nil {
		t.Errorf("after DeleteReminderStop: want only a's breaker row gone")
	}
}
