package watchdog

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// runRead is one RUN# Query: whether it is strongly consistent, and the last
// run date it reads.
type runRead struct {
	consistent bool
	to         string
}

// recordRunReads records each RUN# Query of the fake, by pipeline key, in call
// order, and fails those of pipeline key failPK that read through failTo.
func recordRunReads(fake *storetest.FakeDynamo, failPK, failTo string) map[string][]runRead {
	reads := map[string][]runRead{}
	query := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		pk, _ := in.ExpressionAttributeValues[":pk"].(*ddbtypes.AttributeValueMemberS)
		from, _ := in.ExpressionAttributeValues[":from"].(*ddbtypes.AttributeValueMemberS)
		if pk == nil || from == nil || !strings.HasPrefix(from.Value, types.RunSK("")) {
			return query(ctx, in)
		}
		to := in.ExpressionAttributeValues[":to"].(*ddbtypes.AttributeValueMemberS).Value
		reads[pk.Value] = append(reads[pk.Value], runRead{aws.ToBool(in.ConsistentRead), strings.TrimSuffix(to, "~")})
		if pk.Value == failPK && strings.TrimSuffix(to, "~") == failTo {
			return nil, errors.New("query failed")
		}
		return query(ctx, in)
	}
	return reads
}

// TestHandleWatchdog_RunReads pins the RUN# Queries of one pass at 09:00 on
// slaTestDate, per pipeline in call order. Each read is strongly consistent,
// so the checks see the rows reconciliation just wrote or deleted. Run
// reconciliation reads first, through 7 days ahead, then the start-by check,
// the SLA alerts and the cutoff check read through 2 days ahead. Sensor
// reconciliation reads over its sensor dates (p's 2026-03-01, past its
// cutoff with no trigger row) and the include start-by check over the listed
// dates of its lookback (incl's 2026-03-09). "p" is read by all six but the
// include check, "dry" (a dry run) by reconciliation and the SLA alerts,
// "nosla" (no SLA) by all but the sensor and include reads, since a started
// run keeps the SLA its row holds, "incl" (include dates, no SLA) by
// reconciliation, the include check, the SLA alerts and the cutoff check.
func TestHandleWatchdog_RunReads(t *testing.T) {
	d, mem, _ := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.Schedule.Cron = "0 8 * * *" })
	addPipelineCopy(t, mem, "dry", dryRunHTTP)
	addPipelineCopy(t, mem, "nosla", func(c *types.PipelineConfig) { c.SLA = nil })
	addPipelineCopy(t, mem, "incl", func(c *types.PipelineConfig) {
		c.SLA, c.Schedule.Cron, c.Schedule.Include = nil, "", &types.InclusionConfig{Dates: []string{"2026-03-09"}}
	})
	putSensor(t, mem, "p", "upstream", map[string]interface{}{"date": "2026-03-01"})
	reads := recordRunReads(d.Store.Client.(*storetest.FakeDynamo), "", "")

	if err := HandleWatchdog(context.Background(), d); err != nil {
		t.Fatalf("HandleWatchdog: %v", err)
	}

	reconcile, check := runRead{true, types.RunSK("2026-03-17")}, runRead{true, types.RunSK("2026-03-12")}
	sensors, include := runRead{true, types.RunSK("2026-03-01")}, runRead{true, types.RunSK("2026-03-09")}
	want := map[string][]runRead{
		types.PipelinePK("p"):     {reconcile, check, sensors, check, check},
		types.PipelinePK("dry"):   {reconcile, check},
		types.PipelinePK("nosla"): {reconcile, check, check, check},
		types.PipelinePK("incl"):  {reconcile, include, check, check},
	}
	if !maps.EqualFunc(reads, want, slices.Equal[[]runRead]) {
		t.Errorf("RUN# reads = %v, want %v", reads, want)
	}
}

// TestHandleWatchdog_ReconcileFails: run reconciliation failing for p (its
// RUN# read through 7 days ahead fails) fails the pass with one
// WATCHDOG_DEGRADED naming the check. q is still reconciled, and the later
// checks still run: p's start-by check alerts its stored 08:00 run. The
// running trigger Query fails too, failing the stale and overdue checks, and
// the failed checks keep the order they ran in, so reconciliation running
// first is pinned.
func TestHandleWatchdog_ReconcileFails(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "", func(c *types.PipelineConfig) { c.Schedule.Cron, c.SLA = "0 8 * * *", nil })
	addPipelineCopy(t, mem, "q")
	fake := d.Store.Client.(*storetest.FakeDynamo)
	recordRunReads(fake, types.PipelinePK("p"), types.RunSK("2026-03-17"))
	query := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if live, _ := in.ExpressionAttributeValues[":live"].(*ddbtypes.AttributeValueMemberS); live != nil && live.Value == types.LiveRunning {
			return nil, errors.New("running trigger query failed")
		}
		return query(ctx, in)
	}

	err := HandleWatchdog(context.Background(), d)

	if err == nil || !strings.Contains(err.Error(), "run-reconciliation: pipeline p: ") || strings.Contains(err.Error(), "pipeline q") {
		t.Fatalf("err = %v, want run-reconciliation failed for p alone", err)
	}
	failed := published(rec, types.EventWatchdogDegraded, "")
	if len(failed) != 1 || fmt.Sprint(failed[0].Detail["checks"]) != "[run-reconciliation stale-triggers overdue-runs]" {
		t.Errorf("WATCHDOG_DEGRADED = %+v, want one naming run-reconciliation, stale-triggers, overdue-runs", failed)
	}
	if missed := published(rec, types.EventScheduleMissed, "p"); len(missed) != 1 || missed[0].Date != slaTestDate {
		t.Errorf("SCHEDULE_MISSED for p = %+v, want one for %s", missed, slaTestDate)
	}
	for id, want := range map[string]bool{"p": false, "q": true} {
		if got := mem.Get("control", types.PipelinePK(id), types.RunSK("2026-03-12")) != nil; got != want {
			t.Errorf("%s RUN# row for 2026-03-12 created = %v, want %v", id, got, want)
		}
	}
}
