package watchdog

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// clearCase is one problem row and the trigger row of its date on schedule
// cron. An empty pipeline is orders-daily.
type clearCase struct {
	name, pipeline, date, eventType string
	status, startedAt, completedAt  string // the trigger row; no status means none
	verdict                         string // the trigger row's slaVerdict
	raisedFor                       string // the problem row's completedAt
	triggerDate                     string // the trigger row's date when not the problem's
	wantDeleted                     bool
}

func (c clearCase) pipelineID() string {
	if c.pipeline == "" {
		return "orders-daily"
	}
	return c.pipeline
}

// readFailsDate is the date whose trigger read fails in clearCases.
const readFailsDate = "2026-11-21"

// clearCases is one problem per line, each on its own date or pipeline.
func clearCases() []clearCase {
	const (
		running, completed, failed = types.TriggerStatusRunning, types.TriggerStatusCompleted, types.TriggerStatusFailedFinal
		done, irregular, dates     = "2026-11-30T07:00:00Z", "IRREGULAR_SCHEDULE_MISSED", "orders-dates"
		rerun, dry                 = "MANUAL_RERUN_REQUIRED", "orders-dry"
	)
	return []clearCase{
		{name: "missed, job started", date: "2026-11-01", eventType: "SCHEDULE_MISSED", status: running, startedAt: done, wantDeleted: true},
		{name: "missed, no trigger row", date: "2026-11-02", eventType: "SCHEDULE_MISSED"},
		{name: "missed, run closed", date: "2026-11-03", eventType: "SCHEDULE_MISSED", status: failed, wantDeleted: true},
		{name: "missed, lock held, not started", date: "2026-11-04", eventType: "SCHEDULE_MISSED", status: running},
		{name: "irregular missed, run completed", pipeline: dates, date: "2026-11-05", eventType: irregular, status: completed, wantDeleted: true},
		{name: "irregular missed, hourly row started", pipeline: dates, date: "2026-11-22", eventType: irregular, status: running, startedAt: done, triggerDate: "2026-11-22T05", wantDeleted: true},
		{name: "irregular missed, hourly row not started", pipeline: dates, date: "2026-11-23", eventType: irregular, status: running, triggerDate: "2026-11-23T05"},
		{name: "irregular missed, no trigger row", pipeline: dates, date: "2026-11-24", eventType: irregular},
		{name: "irregular missed, date dropped from the config", pipeline: dates, date: "2026-11-27", eventType: irregular, wantDeleted: true},
		{name: "retries exhausted, completed", date: "2026-11-06", eventType: "RETRY_EXHAUSTED", status: completed, wantDeleted: true},
		{name: "retries exhausted, failed final", date: "2026-11-07", eventType: "RETRY_EXHAUSTED", status: failed},
		{name: "retries exhausted, rerun running", date: "2026-11-08", eventType: "RETRY_EXHAUSTED", status: running},
		{name: "validation exhausted, completed", date: "2026-11-09", eventType: "VALIDATION_EXHAUSTED", status: completed, wantDeleted: true},
		{name: "cutoff expired, closed", date: "2026-11-10", eventType: "SENSOR_DEADLINE_EXPIRED", status: failed},
		{name: "cutoff expired, rerun completed", date: "2026-11-11", eventType: "SENSOR_DEADLINE_EXPIRED", status: completed, wantDeleted: true},
		{name: "run timed out, closed", date: "2026-11-28", eventType: "SFN_TIMEOUT", status: failed},
		{name: "run timed out, rerun completed", date: "2026-11-29", eventType: "SFN_TIMEOUT", status: completed, wantDeleted: true},
		{name: "infra failure, failed final", date: "2026-11-30", eventType: "INFRA_FAILURE", status: failed},
		{name: "infra failure, rerun running", date: "2026-12-01", eventType: "INFRA_FAILURE", status: running},
		{name: "infra failure, rerun completed", date: "2026-12-02", eventType: "INFRA_FAILURE", status: completed, wantDeleted: true},
		{name: "outcome unknown, failed final", date: "2026-12-04", eventType: "JOB_OUTCOME_UNKNOWN", status: failed},
		{name: "outcome unknown, rerun running", date: "2026-12-05", eventType: "JOB_OUTCOME_UNKNOWN", status: running},
		{name: "outcome unknown, rerun completed", date: "2026-12-06", eventType: "JOB_OUTCOME_UNKNOWN", status: completed, wantDeleted: true},
		{name: "sla breach, completed", date: "2026-11-12", eventType: "SLA_BREACH", status: completed, wantDeleted: true},
		{name: "sla breach, running", date: "2026-11-13", eventType: "SLA_BREACH", status: running},
		{name: "sla breach, rerun running on a date with a verdict", date: "2026-12-03", eventType: "SLA_BREACH", status: running, verdict: "SLA_BREACH"},
		{name: "relative sla breach, failed final", date: "2026-11-14", eventType: "RELATIVE_SLA_BREACH", status: failed, wantDeleted: true},
		{name: "run overdue, running", date: "2026-12-07", eventType: "RUN_OVERDUE", status: running},
		{name: "run overdue, failed final", date: "2026-12-08", eventType: "RUN_OVERDUE", status: failed, wantDeleted: true},
		{name: "manual rerun, new completion", date: "2026-11-15", eventType: rerun, status: completed, completedAt: "2026-11-30T09:00:00Z", raisedFor: done, wantDeleted: true},
		{name: "manual rerun, rerun running", date: "2026-11-16", eventType: rerun, status: running, completedAt: done, raisedFor: done, wantDeleted: true},
		{name: "manual rerun, same completion", date: "2026-11-17", eventType: rerun, status: completed, completedAt: done, raisedFor: done},
		{name: "config gone", pipeline: "gone", date: "2026-11-18", eventType: "SCHEDULE_MISSED", wantDeleted: true},
		{name: "config rejected", pipeline: "orders-broken", date: "2026-11-18", eventType: "SCHEDULE_MISSED"},
		{name: "dry run, not started", pipeline: dry, date: "2026-11-18", eventType: "SLA_BREACH", wantDeleted: true},
		{name: "dry run, irregular date not started", pipeline: "orders-dry-dates", date: "2026-11-24", eventType: irregular, wantDeleted: true},
		{name: "dry run, closed at its cutoff", pipeline: dry, date: "2026-11-10", eventType: "SENSOR_DEADLINE_EXPIRED", status: failed, wantDeleted: true},
		{name: "dry run, started and failed", pipeline: dry, date: "2026-11-07", eventType: "RETRY_EXHAUSTED", status: failed, startedAt: done},
		{name: "dry run, started and completed", pipeline: dry, date: "2026-11-06", eventType: "RETRY_EXHAUSTED", status: completed, startedAt: done, wantDeleted: true},
		{name: "dry run, failed trigger read", pipeline: dry, date: readFailsDate, eventType: "SLA_BREACH"},
		{name: "level reminder none", pipeline: "orders-weekly", date: "2026-11-19", eventType: "SCHEDULE_MISSED", wantDeleted: true},
		{name: "date in a calendar", date: "2026-11-25", eventType: "SCHEDULE_MISSED", wantDeleted: true},
		{name: "not a repeating type", date: "2026-11-20", eventType: "JOB_FAILED", wantDeleted: true},
		{name: "failed trigger read", date: readFailsDate, eventType: "SCHEDULE_MISSED"},
	}
}

// TestSendReminders_ClearsProblems: one pass deletes each problem that has
// cleared and keeps the rest, publishing nothing.
func TestSendReminders_ClearsProblems(t *testing.T) {
	tests := clearCases()
	d, rec, _ := reminderDeps(t)
	fake := d.Store.Client.(*storetest.FakeDynamo)
	memGet := fake.GetItemFn
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		if skOf(in.Key) == types.TriggerSK("cron", readFailsDate) {
			return nil, errors.New("throttled")
		}
		return memGet(ctx, in)
	}
	ctx := context.Background()
	for _, tt := range tests {
		seedClearCase(ctx, t, d.Store, tt)
	}

	if err := sendReminders(ctx, d); err != nil {
		t.Fatalf("sendReminders: %v", err)
	}
	problems, err := d.Store.ListOpenProblems(ctx)
	must(t, err)
	left := map[string]bool{}
	for _, p := range problems {
		left[p.PipelineID+"#"+p.Date+"#"+p.Type] = true
	}
	for _, tt := range tests {
		if kept := left[tt.pipelineID()+"#"+tt.date+"#"+tt.eventType]; kept == tt.wantDeleted {
			t.Errorf("%s: kept = %v, want deleted = %v", tt.name, kept, tt.wantDeleted)
		}
	}
	if len(rec.events) != 0 {
		t.Errorf("published %v, want nothing", rec.events)
	}
}

// passCase is one sendReminders pass over an SLA_BREACH row for 2026-11-01
// for each pipeline in open, after setup.
type passCase struct {
	name     string
	open     []string
	setup    func(t *testing.T, d *lambda.Deps, f *storetest.FakeDynamo, mem *storetest.Mem)
	wantErr  error
	wantLeft []string
}

var errThrottled = errors.New("throttled")

func failProblemRead(_ *testing.T, _ *lambda.Deps, f *storetest.FakeDynamo, _ *storetest.Mem) {
	memQuery := f.QueryFn
	f.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if storetest.LiveValue(in) == types.LiveProblem {
			return nil, errThrottled
		}
		return memQuery(ctx, in)
	}
}

func failConfigRead(_ *testing.T, _ *lambda.Deps, f *storetest.FakeDynamo, _ *storetest.Mem) {
	memQuery := f.QueryFn
	f.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if storetest.LiveValue(in) == types.LiveConfig {
			return nil, errThrottled
		}
		return memQuery(ctx, in)
	}
}

func failMappingRead(_ *testing.T, _ *lambda.Deps, f *storetest.FakeDynamo, _ *storetest.Mem) {
	memGet := f.GetItemFn
	f.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		if skOf(in.Key) == types.MappingSK {
			return nil, errThrottled
		}
		return memGet(ctx, in)
	}
}

func passCases() []passCase {
	gone := []string{"gone"}
	return []passCase{
		{name: "config and level changed since the cached load", open: []string{"orders-new", "orders-weekly"},
			setup: func(t *testing.T, d *lambda.Deps, _ *storetest.FakeDynamo, mem *storetest.Mem) {
				_, err := d.ConfigCache.GetAll(context.Background())
				must(t, err)
				putConfig(t, mem, "orders-new", nil)
				putMapping(mem, `{"pipelines":{"orders-weekly":{"criticality":"critical"}},"levels":{"critical":{"reminder":"10m"}}}`)
			}, wantLeft: []string{"orders-new", "orders-weekly"}},
		{name: "mapping does not decode", open: []string{"gone", "orders-daily", "orders-weekly"},
			setup: func(_ *testing.T, _ *lambda.Deps, _ *storetest.FakeDynamo, mem *storetest.Mem) {
				putMapping(mem, "{")
			},
			wantLeft: []string{"orders-daily", "orders-weekly"}},
		{name: "problem read fails", open: gone, wantErr: errThrottled, wantLeft: gone, setup: failProblemRead},
		{name: "config read fails", open: gone, wantErr: errThrottled, wantLeft: gone, setup: failConfigRead},
		{name: "mapping read fails", open: gone, wantErr: errThrottled, wantLeft: gone, setup: failMappingRead},
		{name: "failed delete, the next row still cleared", open: []string{"gone-a", "gone-b"}, wantErr: errThrottled,
			wantLeft: []string{"gone-a"}, setup: func(_ *testing.T, _ *lambda.Deps, f *storetest.FakeDynamo, _ *storetest.Mem) {
				memDelete := f.DeleteItemFn
				f.DeleteItemFn = func(ctx context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
					if pk, _ := in.Key["PK"].(*ddbtypes.AttributeValueMemberS); pk.Value == types.PipelinePK("gone-a") {
						return nil, errThrottled
					}
					return memDelete(ctx, in)
				}
			}},
		{name: "row reopened after the read", open: gone, wantLeft: gone,
			setup: func(_ *testing.T, _ *lambda.Deps, f *storetest.FakeDynamo, mem *storetest.Mem) {
				memQuery := f.QueryFn
				f.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
					out, err := memQuery(ctx, in)
					if storetest.LiveValue(in) != types.LiveProblem {
						return out, err
					}
					if row := mem.Get("control", types.PipelinePK("gone"), types.ProblemSK("2026-11-01", "SLA_BREACH")); row != nil {
						row["firstSeen"] = &ddbtypes.AttributeValueMemberS{Value: "2026-11-30T10:05:00Z"}
						mem.Put("control", row)
					}
					return out, err
				}
			}},
	}
}

// TestSendReminders_Passes: loads, failures and races around the deletes,
// one pass per case (passCases).
func TestSendReminders_Passes(t *testing.T) {
	for _, tt := range passCases() {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			d, _, mem := reminderDeps(t)
			for _, id := range tt.open {
				openProblem(ctx, t, d.Store, id, "SLA_BREACH")
			}
			if tt.setup != nil {
				tt.setup(t, d, d.Store.Client.(*storetest.FakeDynamo), mem)
			}

			if err := sendReminders(ctx, d); !errors.Is(err, tt.wantErr) || (err == nil) != (tt.wantErr == nil) {
				t.Errorf("err = %v, want %v", err, tt.wantErr)
			}
			var left []string
			for _, id := range tt.open {
				if mem.Get("control", types.PipelinePK(id), types.ProblemSK("2026-11-01", "SLA_BREACH")) != nil {
					left = append(left, id)
				}
			}
			if !slices.Equal(left, tt.wantLeft) {
				t.Errorf("rows left for %v, want %v", left, tt.wantLeft)
			}
		})
	}
}

// seedClearCase writes c's trigger row, when it has a status, and its problem
// row. A completedAt is set before the status, so a row can hold both.
func seedClearCase(ctx context.Context, t *testing.T, s *store.Store, c clearCase) {
	t.Helper()
	id, trDate := c.pipelineID(), c.date
	if c.triggerDate != "" {
		trDate = c.triggerDate
	}
	if c.completedAt != "" {
		at, _ := time.Parse(time.RFC3339, c.completedAt)
		must(t, s.MarkTriggerCompleted(ctx, id, "cron", trDate, at))
	}
	if c.status != "" {
		must(t, s.SetTriggerStatus(ctx, id, "cron", trDate, c.status))
	}
	if c.startedAt != "" {
		at, _ := time.Parse(time.RFC3339, c.startedAt)
		must(t, s.MarkTriggerStarted(ctx, id, "cron", trDate, at, "", 0))
	}
	if c.verdict != "" {
		must(t, s.RecordSLAVerdict(ctx, id, "cron", trDate, c.verdict))
	}
	must(t, s.OpenProblem(ctx, store.Problem{PipelineID: id, Schedule: "cron", Date: c.date, Type: c.eventType, CompletedAt: c.raisedFor}))
}

// openProblem opens the pipeline's eventType problem for 2026-11-01 on cron.
func openProblem(ctx context.Context, t *testing.T, s *store.Store, pipelineID, eventType string) {
	t.Helper()
	must(t, s.OpenProblem(ctx, store.Problem{PipelineID: pipelineID, Schedule: "cron", Date: "2026-11-01", Type: eventType}))
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// reminderDeps wires an in-memory store with orders-daily (critical, shutdown
// calendar 2026-11-25 to 26), orders-weekly (non-critical, reminder none),
// orders-dates (four inclusion dates), orders-dry, orders-dry-dates (one
// inclusion date) and orders-broken (rejected).
func reminderDeps(t *testing.T) (*lambda.Deps, *slaRecorder, *storetest.Mem) {
	t.Helper()
	fake, mem := storetest.NewMem()
	putMapping(mem, `{"calendars":{"shutdown":[{"from":"2026-11-25","to":"2026-11-26"}]},`+
		`"pipelines":{"orders-daily":{"criticality":"critical"},"orders-weekly":{"criticality":"non-critical"}},`+
		`"levels":{"critical":{"reminder":"10m"},"non-critical":{"reminder":"none"}}}`)
	putConfig(t, mem, "orders-daily", func(c *types.PipelineConfig) {
		c.Schedule.Exclude = &types.ExclusionConfig{Calendars: []string{"shutdown"}}
	})
	putConfig(t, mem, "orders-weekly", nil)
	putConfig(t, mem, "orders-dates", func(c *types.PipelineConfig) {
		c.Schedule.Include = &types.InclusionConfig{Dates: []string{"2026-11-05", "2026-11-22", "2026-11-23", "2026-11-24"}}
	})
	putConfig(t, mem, "orders-dry", dryRunHTTP)
	putConfig(t, mem, "orders-dry-dates", func(c *types.PipelineConfig) {
		dryRunHTTP(c)
		c.Schedule.Include = &types.InclusionConfig{Dates: []string{"2026-11-24"}}
	})
	mem.Put("control", storetest.ConfigRow(types.PipelinePK("orders-broken"), `{"pipeline":{"id":"orders-broken"}}`))
	s := storetest.NewStore(fake)
	now := time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	rec := &slaRecorder{}
	d := &lambda.Deps{Store: s, ConfigCache: store.NewConfigCache(s, time.Minute), Mapping: store.NewMappingCache(s, time.Minute),
		EventBridge: rec, EventBusName: "bus", NowFunc: func() time.Time { return now },
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	d.ConfigCache.Mapping = d.Mapping
	return d, rec, mem
}

// putConfig writes a valid sensor-triggered glue CONFIG row for id, changed
// by edit, with a daily cron when edit sets neither a cron nor include dates.
func putConfig(t *testing.T, mem *storetest.Mem, id string, edit func(*types.PipelineConfig)) {
	t.Helper()
	cfg := types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: id},
		Job:      types.JobConfig{Type: types.TriggerGlue, Config: map[string]interface{}{"jobName": "etl"}},
		Schedule: types.ScheduleConfig{Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59"}}}
	if edit != nil {
		edit(&cfg)
	}
	if cfg.Schedule.Cron == "" && cfg.Schedule.Include == nil {
		cfg.Schedule.Cron = "0 6 * * *"
	}
	data, err := json.Marshal(cfg)
	must(t, err)
	mem.Put("control", storetest.ConfigRow(types.PipelinePK(id), string(data)))
}

func putMapping(mem *storetest.Mem, mapping string) {
	mem.Put("control", sItem("PK", types.MappingPK, "SK", types.MappingSK, "mapping", mapping))
}

func skOf(key map[string]ddbtypes.AttributeValue) string {
	sk, _ := key["SK"].(*ddbtypes.AttributeValueMemberS)
	if sk == nil {
		return ""
	}
	return sk.Value
}
