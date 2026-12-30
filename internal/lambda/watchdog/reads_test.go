package watchdog

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"maps"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// readsNow is the pass's clock: 10:00 UTC, after the daily pipeline's 06:00
// start-by and the relative pipeline's 09:00 breach, before the 11:00 SLA
// warning.
var readsNow = time.Date(2026, 11, 30, 10, 0, 0, 0, time.UTC)

// TestHandleWatchdog_Reads pins the DynamoDB reads of one full pass over a
// fixed fixture (readsFixture), per call kind and table, as DynamoDB bills
// them (storetest.CountReads). A change to the reads changes these numbers.
func TestHandleWatchdog_Reads(t *testing.T) {
	t.Setenv("SKIP_SCHEDULER", "")
	fake, mem := storetest.NewMem()
	s := storetest.NewStore(fake)
	s.Now = func() time.Time { return readsNow }
	readsFixture(t, s, mem)
	rec := &slaRecorder{}
	d := &lambda.Deps{Store: s, ConfigCache: store.NewConfigCache(s, 5*time.Minute), Mapping: store.NewMappingCache(s, 5*time.Minute),
		Scheduler: rec, EventBridge: rec, EventBusName: "bus", NowFunc: func() time.Time { return readsNow },
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	d.ConfigCache.Mapping = d.Mapping
	const rows = 2382  // control rows; a pass runs no Scan, so it never reads them all
	const configs = 3  // CONFIG rows, all on the live index
	const running = 1  // RUNNING trigger rows, all on the live index
	const problems = 2 // PROBLEM# rows, all on the live index, one each for daily and relative
	if n := len(mem.Items("control")); n != rows {
		t.Fatalf("control rows = %d, want %d", n, rows)
	}
	reads := storetest.CountReads(fake, mem)

	if err := HandleWatchdog(context.Background(), d); err != nil {
		t.Fatalf("HandleWatchdog: %v", err)
	}

	query, get := storetest.ReadKey{Op: "Query", Table: "control"}, storetest.ReadKey{Op: "GetItem", Table: "control"}
	jobs := storetest.ReadKey{Op: "Query", Table: "joblog"}
	sources := []struct {
		key          storetest.ReadKey
		calls, items int
	}{
		{query, 1, running},      // ListRunningTriggers: live index Query
		{query, 1, running},      // overdue runs: ListRunningTriggers, live index Query
		{query, 1, configs},      // ListConfigs, first config load: live index Query
		{get, 1, 1},              // mapping row, first config load
		{query, 3, 202 + 9},      // run reconciliation: ListRunsConsistent, 2026-11-22 to 12-07, hourly and daily, none for relative
		{query, 6, 202 + 9 + 8},  // run reconciliation: ListTriggersConsistent, cron and stream for each, hourly, relative and daily
		{query, 3, 781},          // reconciliation: GetSensorsWithPrefix, trigger key rows only, 30 + 720 + 31
		{query, 3, 8 + 193 + 9},  // reconciliation: ListTriggersConsistent over dates up to 8 days past their cutoff, daily 22 to 29, hourly 22T09 to 30T09, relative 22 to 30
		{query, 3, 11 + 263 + 2}, // start-by: ListRunsConsistent from 2026-11-22 to 12-02, the stored rows and those created through 12-02
		{query, 1 + 1, 8 + 202},  // start-by: ListTriggersConsistent, daily 22 to 29 (none today) and hourly 22T00 to 30T09
		{get, 1, 1},              // start-by: schedule-missed marker, today not started
		{query, 3, 11 + 263 + 2}, // SLA: ListRunsConsistent for every pipeline, as for start-by, since a started run keeps its row's SLA with no sla in the config
		{get, 1, 1},              // SLA: GetTrigger, daily today only (every other breach has passed, and hourly and relative have no sla.deadline)
		{jobs, 1, 0},             // SLA: RunFinished reads job rows, no trigger row today
		{query, 3, 11 + 263 + 2}, // cutoff: ListRunsConsistent, as for start-by
		{query, 1 + 1, 8 + 202},  // cutoff: ListTriggersConsistent, daily 22 to 29 and hourly 22T00 to 30T09, none for relative, whose rows are all ahead
		{query, 1, 8},            // post-run: ListTriggers, daily, 2026-11-22 to 29
		{get, 1, 1},              // post-run: postrun-check marker, 2026-11-29 (sensor deadline 23h ago)
		{query, 1, 9},            // relative SLA: GetSensorsBetween, first arrivals 2026-11-22 to today
		{get, 1, 1},              // relative SLA: breach marker, today (every other breach is over 24h ago)
		{query, 1, problems},     // reminders: ListOpenProblems, live index Query
		{query, 2, 0},            // reminders: STOP_REMINDERS# Query per pipeline with a problem, none written
		{query, 1, configs},      // reminders: ListConfigs after Invalidate, live index Query
		{get, 1, 1},              // reminders: mapping row after Invalidate
		{get, 2, 2},              // reminders: GetTrigger per problem
	}
	want := map[storetest.ReadKey]storetest.Tally{}
	for _, src := range sources {
		w := want[src.key]
		want[src.key] = storetest.Tally{Calls: w.Calls + src.calls, Items: w.Items + src.items}
	}
	if got := reads.Tallies(); !maps.Equal(got, want) {
		t.Errorf("reads per kind and table:\n got  %v\n want %v", got, want)
	}
}

// readsFixture seeds the mapping (critical, 10m reminders) and three
// sensor-triggered pipelines on schedule.period current, each with 30 days
// of COMPLETED trigger rows (2026-10-31 through 2026-11-29 unless said
// otherwise) and one user sensor row per run:
//   - daily: cron 06:00 start-by, sla.deadline 12:00, post-run rules with a
//     4h sensor timeout, RUN# rows through today with startBy only (run
//     reconciliation leaves them, as their times have passed), a
//     postrun-check marker per completed date, today not started
//     (schedule-missed marker and an open SCHEDULE_MISSED problem),
//   - hourly: 720 hourly runs with RUN# rows (startBy only), 2026-10-31T10
//     through 2026-11-30T09, an hourly cron and no SLA,
//   - relative: cron 06:00 start-by with no RUN# rows before the pass,
//     sla.maxDuration 2h
//     and a first-sensor-arrival row at 07:00
//     per date; today RUNNING past its 09:00 breach (breach marker and an
//     open RELATIVE_SLA_BREACH problem).
func readsFixture(t *testing.T, s *store.Store, mem *storetest.Mem) {
	t.Helper()
	putMapping(mem, `{"levels":{"critical":{"reminder":"10m"}}}`)
	exists := types.CheckExists
	putReadsConfig(t, mem, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "daily"},
		Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Period: types.SchedulePeriodCurrent, Trigger: &types.TriggerCondition{Key: "daily-upstream", Check: exists, Cutoff: "23:59"}},
		SLA:      &types.SLAConfig{Deadline: "12:00", ExpectedDuration: "1h"},
		PostRun:  &types.PostRunConfig{Rules: []types.ValidationRule{{Key: "daily-quality", Check: exists}}, SensorTimeout: "4h"}})
	putReadsConfig(t, mem, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "hourly"},
		Schedule: types.ScheduleConfig{Cron: "0 * * * *", Period: types.SchedulePeriodCurrent, Trigger: &types.TriggerCondition{Key: "hourly-upstream", Check: exists, Cutoff: ":59"}}})
	putReadsConfig(t, mem, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "relative"},
		Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Period: types.SchedulePeriodCurrent, Trigger: &types.TriggerCondition{Key: "relative-upstream", Check: exists, Cutoff: "23:59"}},
		SLA:      &types.SLAConfig{MaxDuration: "2h"}})

	start := time.Date(2026, 10, 31, 0, 0, 0, 0, time.UTC)
	for day := range 31 {
		at := start.AddDate(0, 0, day)
		date := at.Format("2006-01-02")
		mem.Put("control", runRowItem("daily", "0 6 * * *", "", date))
		putSensor(t, mem, "relative", "relative-upstream#"+date, map[string]interface{}{"date": date})
		putSensor(t, mem, "relative", "first-sensor-arrival#"+date, map[string]interface{}{"arrivedAt": at.Add(7 * time.Hour).Format(time.RFC3339)})
		if day == 30 { // today
			break
		}
		putCompleted(t, mem, "daily", types.TriggerSK("cron", date), at.Add(6*time.Hour))
		putSensor(t, mem, "daily", "daily-upstream#"+date, map[string]interface{}{"date": date})
		putSensor(t, mem, "daily", "postrun-check#"+date, map[string]interface{}{"arrived": "true"})
		putCompleted(t, mem, "relative", types.TriggerSK("cron", date), at.Add(7*time.Hour))
	}
	for hour := range 720 {
		at := start.Add(time.Duration(10+hour) * time.Hour)
		key := at.Format("2006-01-02T15")
		mem.Put("control", runRowItem("hourly", "0 * * * *", "", key))
		putCompleted(t, mem, "hourly", types.TriggerSK("cron", key), at)
		putSensor(t, mem, "hourly", "hourly-upstream#"+key, map[string]interface{}{"date": at.Format("2006-01-02"), "hour": at.Format("15")})
	}

	putSensor(t, mem, "daily", "schedule-missed-check#2026-11-30", map[string]interface{}{"alerted": "true"})
	putSensor(t, mem, "relative", "relative-sla-breach-check#2026-11-30", map[string]interface{}{"alerted": "true"})
	ctx := context.Background()
	_, err := s.AcquireTriggerLock(ctx, "relative", "cron", "2026-11-30", 2*time.Hour)
	must(t, err)
	must(t, s.MarkTriggerStarted(ctx, "relative", "cron", "2026-11-30", time.Date(2026, 11, 30, 7, 5, 0, 0, time.UTC), "", 0))
	must(t, s.OpenProblem(ctx, store.Problem{PipelineID: "daily", Schedule: "cron", Date: "2026-11-30", Type: string(types.EventScheduleMissed)}))
	must(t, s.OpenProblem(ctx, store.Problem{PipelineID: "relative", Schedule: "cron", Date: "2026-11-30", Type: string(types.EventRelativeSLABreach)}))
}

// putReadsConfig stores cfg as a CONFIG row with a glue job.
func putReadsConfig(t *testing.T, mem *storetest.Mem, cfg types.PipelineConfig) {
	t.Helper()
	cfg.Job = types.JobConfig{Type: types.TriggerGlue, Config: map[string]interface{}{"jobName": "etl"}}
	data, err := json.Marshal(cfg)
	must(t, err)
	mem.Put("control", storetest.ConfigRow(types.PipelinePK(cfg.Pipeline.ID), string(data)))
}

// putCompleted writes a COMPLETED trigger row started at startedAt and
// completed 50 minutes later.
func putCompleted(t *testing.T, mem *storetest.Mem, id, sk string, startedAt time.Time) {
	t.Helper()
	putRow(t, mem, types.ControlRecord{PK: types.PipelinePK(id), SK: sk, Status: types.TriggerStatusCompleted,
		StartedAt: startedAt.Format(time.RFC3339), CompletedAt: startedAt.Add(50 * time.Minute).Format(time.RFC3339)})
}

func putSensor(t *testing.T, mem *storetest.Mem, id, key string, data map[string]interface{}) {
	t.Helper()
	putRow(t, mem, types.ControlRecord{PK: types.PipelinePK(id), SK: types.SensorSK(key), Data: data})
}

func putRow(t *testing.T, mem *storetest.Mem, rec types.ControlRecord) {
	t.Helper()
	item, err := attributevalue.MarshalMap(rec)
	must(t, err)
	mem.Put("control", item)
}
