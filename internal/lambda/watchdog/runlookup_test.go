package watchdog

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestRunLookupFails: in each check that reads RUN# rows, a failed lookup
// for pipelines p and r (a row whose key is not a run date, or a failed
// Query) is logged as an ERROR for each and returned as an error naming both,
// and they get nothing, while q still gets its start-by alert, cutoff close
// or SLA schedules. Every pipeline has a RUN# row for slaTestDate, due at
// slaDeps' 09:00 clock. Two failing pipelines make a check that stops at the
// first failure miss one of them whatever the map order.
func TestRunLookupFails(t *testing.T) {
	// Events are compared as "<pipeline> <type>".
	events := func(rec *slaRecorder) []string {
		var got []string
		for i, det := range rec.details {
			got = append(got, det.PipelineID+" "+rec.events[i])
		}
		return got
	}
	onePerPipeline := func(evt types.EventDetailType) func(ids ...string) []string {
		return func(ids ...string) []string {
			var want []string
			for _, id := range ids {
				want = append(want, id+" "+string(evt))
			}
			return want
		}
	}
	checks := []struct {
		name   string
		check  func(context.Context, *lambda.Deps) error
		logMsg string
		tweak  func(*types.PipelineConfig)
		got    func(*slaRecorder) []string
		want   func(ids ...string) []string
	}{
		{name: "start-by", check: detectMissedSchedules, logMsg: "run key lookup failed in start-by check",
			tweak: func(c *types.PipelineConfig) { c.Schedule.Cron, c.SLA = "0 8 * * *", nil },
			got:   events, want: onePerPipeline(types.EventScheduleMissed)},
		{name: "cutoff", check: checkTriggerDeadlines, logMsg: "run key lookup failed in cutoff check",
			tweak: func(c *types.PipelineConfig) {
				c.SLA, c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = nil, "08:00", 0
			},
			got: events, want: onePerPipeline(types.EventSensorDeadlineExpired)},
		{name: "SLA", check: scheduleSLAAlerts, logMsg: "run key lookup failed in SLA scheduling",
			tweak: func(*types.PipelineConfig) {},
			got:   func(rec *slaRecorder) []string { return rec.schedules },
			want: func(ids ...string) []string {
				var names []string
				for _, id := range ids {
					names = append(names, lambda.SLAScheduleName(id, "cron", slaTestDate, "warning"),
						lambda.SLAScheduleName(id, "cron", slaTestDate, "breach"))
				}
				return names
			}},
	}
	failures := []struct {
		name    string
		setup   func(fake *storetest.FakeDynamo, mem *storetest.Mem, id string)
		wantErr string // "" means the check returns no error
	}{
		{name: "no bad rows"},
		{name: "bad key", wantErr: `run key "2026-03-10x" is not YYYY-MM-DD`,
			setup: func(_ *storetest.FakeDynamo, mem *storetest.Mem, id string) {
				mem.Put("control", sItem("PK", types.PipelinePK(id), "SK", types.RunSK("2026-03-10x")))
			}},
		{name: "query fails", wantErr: "query failed", setup: failRunQuery},
	}
	for _, c := range checks {
		for _, f := range failures {
			t.Run(c.name+"/"+f.name, func(t *testing.T) {
				d, mem, rec := slaDeps(t, "", "", c.tweak)
				addPipelineCopy(t, mem, "q")
				addPipelineCopy(t, mem, "r")
				failing := []string{"p", "r"}
				for _, id := range failing {
					if f.setup != nil {
						f.setup(d.Store.Client.(*storetest.FakeDynamo), mem, id)
					}
				}
				var logs bytes.Buffer
				d.Logger = slog.New(slog.NewTextHandler(&logs, nil))

				err := c.check(context.Background(), d)

				acted := []string{"p", "q", "r"}
				if f.wantErr == "" {
					if err != nil {
						t.Fatalf("check: %v", err)
					}
				} else {
					acted = []string{"q"}
					if err == nil || strings.Count(err.Error(), f.wantErr) != len(failing) || strings.Contains(err.Error(), `"q"`) {
						t.Fatalf("err = %v, want %q once for each of %v and nothing for q", err, f.wantErr, failing)
					}
					for _, id := range failing {
						if !strings.Contains(err.Error(), `"`+id+`"`) {
							t.Errorf("err = %v, want it to name %q", err, id)
						}
						if !strings.Contains(logs.String(), `level=ERROR msg="`+c.logMsg+`" pipelineId=`+id) {
							t.Errorf("want %q logged for %s; logs: %s", c.logMsg, id, logs.String())
						}
					}
				}
				got := slices.Sorted(slices.Values(c.got(rec)))
				if want := slices.Sorted(slices.Values(c.want(acted...))); !slices.Equal(got, want) {
					t.Errorf("acted on %v, want %v", got, want)
				}
			})
		}
	}
}

// TestHandleWatchdog_BadRunKey: a RUN# row whose key is not a run date fails
// the three checks that read RUN# rows, so the pass publishes one
// WATCHDOG_DEGRADED naming them and returns the error.
func TestHandleWatchdog_BadRunKey(t *testing.T) {
	d, mem, rec := slaDeps(t, "", "")
	mem.Put("control", sItem("PK", types.PipelinePK("p"), "SK", types.RunSK("2026-03-10x")))

	err := HandleWatchdog(context.Background(), d)

	if err == nil || !strings.Contains(err.Error(), `run key "2026-03-10x"`) {
		t.Fatalf("HandleWatchdog err = %v, want one naming the bad key", err)
	}
	var degraded []string
	for i, evt := range rec.events {
		if evt == string(types.EventWatchdogDegraded) {
			degraded = append(degraded, rec.details[i].Message)
		}
	}
	if want := []string{"watchdog checks failed: missed-schedules, sla-scheduling, trigger-deadlines"}; !slices.Equal(degraded, want) {
		t.Fatalf("WATCHDOG_DEGRADED messages = %q, want %q", degraded, want)
	}
}

// failRunQuery makes every RUN# Query for pipeline id fail.
func failRunQuery(fake *storetest.FakeDynamo, _ *storetest.Mem, id string) {
	query := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		pk, _ := in.ExpressionAttributeValues[":pk"].(*ddbtypes.AttributeValueMemberS)
		from, _ := in.ExpressionAttributeValues[":from"].(*ddbtypes.AttributeValueMemberS)
		if pk != nil && from != nil && pk.Value == types.PipelinePK(id) && strings.HasPrefix(from.Value, types.RunSK("")) {
			return nil, errors.New("query failed")
		}
		return query(ctx, in)
	}
}

// addPipelineCopy stores p's config as pipeline id, with the same RUN# row.
func addPipelineCopy(t *testing.T, mem *storetest.Mem, id string) {
	t.Helper()
	var cfg types.PipelineConfig
	if err := json.Unmarshal([]byte(mem.Get("control", types.PipelinePK("p"), types.ConfigSK)["config"].(*ddbtypes.AttributeValueMemberS).Value), &cfg); err != nil {
		t.Fatal(err)
	}
	cfg.Pipeline.ID = id
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	mem.Put("control", storetest.ConfigRow(types.PipelinePK(id), string(data)))
	mem.Put("control", sItem("PK", types.PipelinePK(id), "SK", types.RunSK(slaTestDate)))
}
