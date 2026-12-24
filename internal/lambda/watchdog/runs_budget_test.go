package watchdog

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// seedOrder makes shufflePipelines use a random source seeded with seed for
// the rest of the test. A test that calls it must not run in parallel.
func seedOrder(t *testing.T, seed uint64) {
	t.Helper()
	r, shuffle := rand.New(rand.NewPCG(seed, seed)), shufflePipelines
	shufflePipelines = func(ids []string) { r.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] }) }
	t.Cleanup(func() { shufflePipelines = shuffle })
}

// watchRunQueries records the pipeline of each RUN# Query in order and fails
// the test on one that is not strongly consistent. hook, when set, answers
// first: an error it returns is the Query's.
func watchRunQueries(t *testing.T, fake *storetest.FakeDynamo, hook func(ctx context.Context) error) *[]string {
	t.Helper()
	var ids []string
	query := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		pk, _ := in.ExpressionAttributeValues[":pk"].(*ddbtypes.AttributeValueMemberS)
		from, _ := in.ExpressionAttributeValues[":from"].(*ddbtypes.AttributeValueMemberS)
		if pk == nil || from == nil || !strings.HasPrefix(from.Value, types.RunSK("")) {
			return query(ctx, in)
		}
		if !aws.ToBool(in.ConsistentRead) {
			t.Error("RUN# Query is not strongly consistent")
		}
		ids = append(ids, strings.TrimPrefix(pk.Value, types.PipelinePK("")))
		if hook != nil {
			if err := hook(ctx); err != nil {
				return nil, err
			}
		}
		return query(ctx, in)
	}
	return &ids
}

func runsConfigs(ids ...string) []types.PipelineConfig {
	var cfgs []types.PipelineConfig
	for _, id := range ids {
		cfgs = append(cfgs, runsConfig(id))
	}
	return cfgs
}

// TestReconcileRuns_Order: without a deadline every pipeline is reconciled,
// its RUN# rows read strongly consistent, in an order the seed sets.
func TestReconcileRuns_Order(t *testing.T) {
	ids := []string{"a", "b", "c", "d", "e"}
	orders := map[uint64][]string{}
	for _, seed := range []uint64{1, 2} {
		seedOrder(t, seed)
		d, fake, _, _ := runsDeps(t, runsNow, runsConfigs(ids...)...)
		queried := watchRunQueries(t, fake, nil)

		must(t, reconcileRuns(context.Background(), d))

		if got := slices.Sorted(slices.Values(*queried)); !slices.Equal(got, ids) {
			t.Errorf("seed %d: pipelines read %v, want each of %v once", seed, *queried, ids)
		}
		orders[seed] = *queried
	}
	if slices.Equal(orders[1], orders[2]) {
		t.Errorf("seeds 1 and 2 both give %v, want different orders", orders[1])
	}
}

// TestReconcileRuns_BudgetStop: once reconcileTimePercent of the time to the
// deadline has passed, no further pipeline starts, and the stop is logged
// with the pipelines left and is no error. A pipeline the budget cut off
// changes no row it read and creates none, is no failure and counts as
// left. A real error of a pipeline tried before the stop is returned, even
// beside the budget's.
func TestReconcileRuns_BudgetStop(t *testing.T) {
	failed := errors.New("query failed")
	tests := []struct {
		name    string
		answer  func(ctx context.Context) error // the RUN# Query's answer once the budget is spent
		wantErr bool
		left    int
	}{
		{"answered, then cut off before its rows", func(context.Context) error { return nil }, false, 3},
		{"cut off by the budget", func(ctx context.Context) error { return ctx.Err() }, false, 3},
		{"failed", func(context.Context) error { return failed }, true, 2},
		{"failed and cut off", func(ctx context.Context) error { return errors.Join(ctx.Err(), failed) }, true, 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seedOrder(t, 1)
			d, fake, _, logs := runsDeps(t, runsNow, runsConfigs("a", "b", "c")...)
			old := runsConfig("p")
			cutoff("11:00")(&old)
			for _, id := range []string{"a", "b", "c"} {
				must(t, d.Store.WriteRun(context.Background(), id, runFrom(t, &old, "2026-03-12")))
			}
			d.Scheduler.(*runsScheduler).calls = nil
			queried := watchRunQueries(t, fake, func(ctx context.Context) error {
				<-ctx.Done()
				return tt.answer(ctx)
			})
			ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
			defer cancel()

			err := reconcileRuns(ctx, d)

			if len(*queried) != 1 {
				t.Fatalf("pipelines started %v, want one", *queried)
			}
			first := (*queried)[0]
			if forFirst := err != nil && strings.Contains(err.Error(), "pipeline "+first+": ") && errors.Is(err, failed); forFirst != tt.wantErr || !tt.wantErr && err != nil {
				t.Errorf("reconcileRuns error = %v, want the failure of %s: %t", err, first, tt.wantErr)
			}
			if line := fmt.Sprintf(`level=WARN msg="run reconciliation stopped for its time budget" pipelinesLeft=%d`, tt.left); strings.Count(logs.String(), line) != 1 {
				t.Errorf("logs = %s, want one line with %s", logs, line)
			}
			if calls := d.Scheduler.(*runsScheduler).calls; len(calls) != 0 {
				t.Errorf("calls %v, want none", calls)
			}
		})
	}
}

// TestReconcileRuns_EveryPipelineReached: when every pass's budget runs out
// during its first pipeline, later passes still reach each pipeline.
func TestReconcileRuns_EveryPipelineReached(t *testing.T) {
	seedOrder(t, 1)
	ids := []string{"a", "b", "c", "d"}
	d, fake, _, _ := runsDeps(t, runsNow, runsConfigs(ids...)...)
	queried := watchRunQueries(t, fake, func(ctx context.Context) error { <-ctx.Done(); return nil })
	reached := map[string]bool{}
	for pass := 1; pass <= 10 && len(reached) < len(ids); pass++ {
		*queried = nil
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		err := reconcileRuns(ctx, d)
		cancel()
		if err != nil || len(*queried) != 1 {
			t.Fatalf("pass %d: error %v, pipelines started %v, want one and no error", pass, err, *queried)
		}
		reached[(*queried)[0]] = true
	}
	if len(reached) != len(ids) {
		t.Errorf("pipelines reached in 10 passes %v, want all of %v", reached, ids)
	}
}

// TestReconcileRuns_ParentDone: a ctx done before or during the pass is no
// stop for time. Its error is returned and logged with the pipelines left,
// and a pipeline it cut off is reported as failed.
func TestReconcileRuns_ParentDone(t *testing.T) {
	stopped := `level=ERROR msg="run reconciliation stopped, its context is done" pipelinesLeft=`
	t.Run("cancelled before the pass", func(t *testing.T) {
		d, fake, _, logs := runsDeps(t, runsNow, runsConfigs("a", "b")...)
		queried := watchRunQueries(t, fake, nil)
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		err := reconcileRuns(ctx, d)

		if !errors.Is(err, context.Canceled) || len(*queried) != 0 {
			t.Errorf("reconcileRuns = %v, pipelines started %v, want context.Canceled and none", err, *queried)
		}
		if !strings.Contains(logs.String(), stopped+"2 ") || strings.Contains(logs.String(), "time budget") {
			t.Errorf("logs = %s, want %s2 and no time budget stop", logs, stopped)
		}
	})
	t.Run("deadline passed during a pipeline", func(t *testing.T) {
		seedOrder(t, 1)
		d, fake, _, logs := runsDeps(t, runsNow, runsConfigs("a", "b", "c")...)
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		defer cancel()
		queried := watchRunQueries(t, fake, func(budget context.Context) error { <-ctx.Done(); return budget.Err() })

		err := reconcileRuns(ctx, d)

		if len(*queried) != 1 {
			t.Fatalf("pipelines started %v, want one", *queried)
		}
		if err == nil || !strings.Contains(err.Error(), "pipeline "+(*queried)[0]+": ") || !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("reconcileRuns error = %v, want the deadline, as the failure of %s", err, (*queried)[0])
		}
		if !strings.Contains(logs.String(), stopped+"2 ") || strings.Contains(logs.String(), "time budget") {
			t.Errorf("logs = %s, want %s2 and no time budget stop", logs, stopped)
		}
	})
}

// TestUnscheduleIDs_OwnSlice: changing the ids returned leaves
// lambda.ScheduleIDs as it was.
func TestUnscheduleIDs_OwnSlice(t *testing.T) {
	saved := slices.Clone(lambda.ScheduleIDs)
	t.Cleanup(func() { copy(lambda.ScheduleIDs, saved) })
	cfg, breach := runsConfig("p"), march(13, 10)
	row := types.RunRecord{RunKey: "2026-03-12", ScheduledFrom: "x", SLABreachAt: &breach}
	for name, want := range map[string]*types.RunRecord{"written by hand": nil, "deleted": nil, "SLA changed": {RunKey: "2026-03-12"}} {
		r := row
		if name == "written by hand" {
			r.ScheduledFrom = ""
		}
		unscheduleIDs(&cfg, r, want)[0] = "changed"
		if !slices.Equal(lambda.ScheduleIDs, saved) {
			t.Fatalf("%s: lambda.ScheduleIDs = %v, want %v", name, lambda.ScheduleIDs, saved)
		}
	}
}
