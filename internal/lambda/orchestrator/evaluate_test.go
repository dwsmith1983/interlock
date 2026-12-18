package orchestrator_test

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/lambda/orchestrator"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

const cutoffDate = "2026-03-10"

// cutoffCfg is a pipeline whose run date 2026-03-10 has a 14:00 UTC cutoff
// and whose one rule needs the "upstream" sensor.
func cutoffCfg() types.PipelineConfig {
	return types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "p"},
		Schedule: types.ScheduleConfig{Trigger: &types.TriggerCondition{
			Key: "ready", Check: types.CheckEquals, Field: "status", Value: "ready", Cutoff: "14:00"}},
		Validation: types.ValidationConfig{Trigger: "ALL", Rules: []types.ValidationRule{{Key: "upstream", Check: types.CheckExists}}},
		Job:        types.JobConfig{Type: types.TriggerHTTP, Config: map[string]interface{}{"url": "https://example.com"}},
	}
}

// at is hh:mm UTC on the cutoff date plus dayOffset days.
func at(dayOffset, hh, mm int) time.Time {
	return time.Date(2026, 3, 10+dayOffset, hh, mm, 0, 0, time.UTC)
}

// cutoffDeps is memDeps for cfg with the clock read from *now.
func cutoffDeps(t *testing.T, cfg types.PipelineConfig, now *time.Time) (*lambda.Deps, *storetest.Mem, *recorder) {
	t.Helper()
	d, mem, rec := memDeps(t, cfg)
	d.NowFunc = func() time.Time { return *now }
	return d, mem, rec
}

// failTablePut makes every PutItem on table fail with err.
func failTablePut(d *lambda.Deps, table string, err error) {
	fake := d.Store.Client.(*storetest.FakeDynamo)
	put := fake.PutItemFn
	fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		if *in.TableName == table {
			return nil, err
		}
		return put(ctx, in)
	}
}

// failTableQuery makes every Query on table fail with err.
func failTableQuery(d *lambda.Deps, table string, err error) {
	fake := d.Store.Client.(*storetest.FakeDynamo)
	query := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if *in.TableName == table {
			return nil, err
		}
		return query(ctx, in)
	}
}

// failRerunQuery makes every Query on the rerun table fail.
func failRerunQuery(d *lambda.Deps) {
	fake := d.Store.Client.(*storetest.FakeDynamo)
	query := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		if *in.TableName == "rerun" {
			return nil, errors.New("dynamodb: throttled")
		}
		return query(ctx, in)
	}
}

func eventList(rec *recorder) []string {
	var got []string
	for _, e := range rec.events {
		got = append(got, e.Type)
	}
	return got
}

// TestEvaluate_Cutoff: at or after the cutoff an evaluation that is not a
// rerun reports cutoff whether or not the rules pass, and writes nothing.
func TestEvaluate_Cutoff(t *testing.T) {
	passed := []string{string(types.EventValidationPassed)}
	type call struct {
		now        time.Time
		wantStatus string
		wantEvents []string // cumulative
	}
	tests := []struct {
		name      string
		tweak     func(*types.PipelineConfig)
		noSensor  bool
		sensorKey string // "" for upstream
		date      string // "" for cutoffDate
		rerun     bool
		failQuery bool
		calls     []call
	}{
		{name: "OneMinuteBeforeReady", calls: []call{{at(0, 13, 59), "passed", passed}}},
		{name: "BeforeCutoffNotReady", noSensor: true, calls: []call{{at(0, 13, 59), "not_ready", nil}}},
		{name: "PerPeriodHourlyKey", date: "2026-03-10T07", sensorKey: "upstream#20260310T07",
			calls: []call{{at(0, 13, 59), "passed", passed}}},
		{name: "PerPeriodDailyKey", date: "2026-03-10", sensorKey: "upstream#20260310",
			calls: []call{{at(0, 13, 59), "passed", passed}}},
		{name: "AtCutoffReady", calls: []call{{at(0, 14, 0), "cutoff", nil}}},
		{name: "AfterCutoffNotReady", noSensor: true, calls: []call{{at(0, 14, 30), "cutoff", nil}}},
		{name: "AfterCutoffRerun", rerun: true, calls: []call{{at(0, 14, 30), "passed", passed}}},
		{name: "RowWithoutCutoff", tweak: func(c *types.PipelineConfig) { c.Schedule.Trigger.Cutoff = "" },
			calls: []call{{at(0, 14, 30), "passed", passed}}},
		{name: "HourlyCutoffDailyDate", tweak: func(c *types.PipelineConfig) { c.Schedule.Trigger.Cutoff = ":15" },
			calls: []call{{at(1, 0, 14), "passed", passed}, {at(1, 0, 15), "cutoff", passed}}},
		{name: "CutoffDayOffset", tweak: func(c *types.PipelineConfig) { c.Schedule.Trigger.CutoffDayOffset = 1 },
			calls: []call{{at(1, 13, 59), "passed", passed}, {at(1, 14, 0), "cutoff", passed}}},
		{name: "RerunLookupFails", failQuery: true, calls: []call{{at(0, 14, 30), "error", nil}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := cutoffCfg()
			if tt.tweak != nil {
				tt.tweak(&cfg)
			}
			now := tt.calls[0].now
			d, mem, rec := cutoffDeps(t, cfg, &now)
			if !tt.noSensor {
				if err := d.Store.WriteSensor(ctx, "p", cmp.Or(tt.sensorKey, "upstream"), map[string]interface{}{"status": "ok", "date": cutoffDate}); err != nil {
					t.Fatalf("write sensor: %v", err)
				}
			}
			if tt.rerun {
				if _, err := d.Store.WriteRerun(ctx, "p", "s", cutoffDate, "manual", ""); err != nil {
					t.Fatalf("write rerun: %v", err)
				}
			}
			if tt.failQuery {
				failRerunQuery(d)
			}
			rec.ops = nil

			for i, c := range tt.calls {
				now = c.now
				out, err := orchestrator.HandleOrchestrator(ctx, d, lambda.OrchestratorInput{
					Mode: "evaluate", PipelineID: "p", ScheduleID: "s", Date: cmp.Or(tt.date, cutoffDate),
				})
				if err != nil {
					t.Fatalf("call %d: evaluate must not return a Lambda error, got %v", i, err)
				}
				if out.Mode != "evaluate" || out.Status != c.wantStatus {
					t.Errorf("call %d: output = %+v, want mode evaluate and status %q", i, out, c.wantStatus)
				}
				if c.wantStatus == "error" && !strings.Contains(out.Error, "dynamodb: throttled") {
					t.Errorf("call %d: error = %q, want the rerun lookup error", i, out.Error)
				}
				if got := eventList(rec); !slices.Equal(got, c.wantEvents) {
					t.Errorf("call %d: events = %v, want %v", i, got, c.wantEvents)
				}
			}
			for _, op := range rec.ops {
				if strings.HasPrefix(op, "status ") {
					t.Errorf("ops = %v, want no trigger status write", rec.ops)
				}
			}
			for _, item := range mem.Items("control") {
				if strings.HasPrefix(strAttr(t, item, "SK"), "TRIGGER#") {
					t.Errorf("control item %v, want no trigger row", item)
				}
			}
		})
	}
}

// TestEvaluate_RuleSensorRunDate: a rule sensor counts only for the run its
// date names. One dated for another run, or with no date, leaves the rule
// failed and is logged with its key, its date and the run date, unless the
// run's own sensor for the rule is there too.
func TestEvaluate_RuleSensorRunDate(t *testing.T) {
	const notDated = "rule sensor not dated for this run"
	type sensors = map[string]map[string]interface{}
	tests := []struct {
		name       string
		runDate    string // "" for cutoffDate
		sensors    sensors
		wantStatus string
		wantLog    []string
	}{
		{name: "SameDatePasses", sensors: sensors{"upstream": {"date": cutoffDate}}, wantStatus: "passed"},
		{name: "YesterdayFails", sensors: sensors{"upstream": {"date": "2026-03-09"}}, wantStatus: "not_ready",
			wantLog: []string{notDated, "sensor=upstream", "sensorDate=2026-03-09", "runDate=" + cutoffDate}},
		{name: "NoDateFails", sensors: sensors{"upstream": {"status": "ok"}}, wantStatus: "not_ready",
			wantLog: []string{notDated, "sensor=upstream", "sensorDate=missing", "runDate=" + cutoffDate}},
		{name: "PerPeriodKeyOtherDateFails", sensors: sensors{"upstream#2026-03-10": {"date": "2026-03-09"}}, wantStatus: "not_ready",
			wantLog: []string{notDated, "sensor=upstream#2026-03-10", "sensorDate=2026-03-09"}},
		{name: "PlainKeyOtherDateWithPerPeriodKeyPasses", wantStatus: "passed",
			sensors: sensors{"upstream": {"date": "2026-03-09"}, "upstream#20260310": {"date": cutoffDate}}},
		{name: "HourlyRunOtherHourFails", runDate: "2026-03-10T07", sensors: sensors{"upstream": {"date": cutoffDate, "hour": "06"}},
			wantStatus: "not_ready", wantLog: []string{notDated, "sensorDate=2026-03-10T06", "runDate=2026-03-10T07"}},
		{name: "HourlyRunDateOnlyPasses", runDate: "2026-03-10T07", sensors: sensors{"upstream": {"date": cutoffDate}}, wantStatus: "passed"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			now := at(0, 12, 0)
			d, _, rec := cutoffDeps(t, cutoffCfg(), &now)
			var logs bytes.Buffer
			d.Logger = slog.New(slog.NewTextHandler(&logs, nil))
			for key, data := range tt.sensors {
				if err := d.Store.WriteSensor(ctx, "p", key, data); err != nil {
					t.Fatalf("write sensor: %v", err)
				}
			}
			// A stale per-period row of another date is history, not logged.
			if err := d.Store.WriteSensor(ctx, "p", "upstream#2026-03-01", map[string]interface{}{"date": "2026-03-01"}); err != nil {
				t.Fatalf("write sensor: %v", err)
			}

			out, err := orchestrator.HandleOrchestrator(ctx, d, lambda.OrchestratorInput{
				Mode: "evaluate", PipelineID: "p", ScheduleID: "s", Date: cmp.Or(tt.runDate, cutoffDate),
			})
			if err != nil {
				t.Fatalf("evaluate must not return a Lambda error, got %v", err)
			}
			if out.Status != tt.wantStatus {
				t.Errorf("status = %q, want %q (results %+v)", out.Status, tt.wantStatus, out.Results)
			}
			if tt.wantStatus == "passed" && !slices.Equal(eventList(rec), []string{string(types.EventValidationPassed)}) {
				t.Errorf("events = %v, want VALIDATION_PASSED", eventList(rec))
			}
			for _, want := range tt.wantLog {
				if !strings.Contains(logs.String(), want) {
					t.Errorf("logs missing %q:\n%s", want, logs.String())
				}
			}
			if tt.wantLog == nil && strings.Contains(logs.String(), notDated) {
				t.Errorf("logs = %s, want no %q line", logs.String(), notDated)
			}
			if strings.Contains(logs.String(), "upstream#2026-03-01") {
				t.Errorf("logs = %s, want the stale per-period row not logged", logs.String())
			}
		})
	}
}
