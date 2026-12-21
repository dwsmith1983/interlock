package stream

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// dryRunConfig is dry-run pipeline p with a cron, a trigger sensor and an http job.
func dryRunConfig() types.PipelineConfig {
	return types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "p"},
		DryRun:   true,
		Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}},
		Job:      types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
	}
}

// TestStreamDryRun_TriggerReadFails: whether the date started is then unknown,
// so the record fails and the stream retries it.
func TestStreamDryRun_TriggerReadFails(t *testing.T) {
	for name, record := range map[string]events.DynamoDBEventRecord{
		"failed job":      jobRecord("INSERT", testDate, types.JobEventFail, ""),
		"rerun request":   rerunRequestRecord("manual", ""),
		"trigger sensor":  sensorRecord(testDate),
		"post-run sensor": postRunRecord("count", "120"),
	} {
		t.Run(name, func(t *testing.T) {
			cfg := dryRunConfig()
			cfg.PostRun = &types.PostRunConfig{Rules: []types.ValidationRule{{Key: "row-count", Check: types.CheckExists}}}
			d, mem, _, eb := jobWorld(t, cfg)
			seedDryRunMarker(mem, testDate, "2026-03-07T07:00:00Z")
			fake := d.Store.Client.(*storetest.FakeDynamo)
			get := fake.GetItemFn
			fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				if strings.HasPrefix(in.Key["SK"].(*ddbtypes.AttributeValueMemberS).Value, "TRIGGER#stream#") {
					return nil, errors.New("throttled")
				}
				return get(ctx, in)
			}

			if err := handleRecord(context.Background(), d, record); err == nil || len(eb.events) != 0 {
				t.Errorf("handleRecord = %v, events %+v, want an error and no events", err, eb.events)
			}
		})
	}
}

// TestStreamDryRun_StartedDate: a trigger or post-run sensor of a date that
// started before the switch to dry run takes the live path. A trigger sensor
// is only late data: it takes no trigger lock, records no first arrival,
// publishes no JOB_TRIGGERED and closes nothing at the cutoff, also when the
// date started under the other schedule ID only. The live post-run check reads
// the configured schedule ID, so a date started under the other one is quiet.
// No case writes the date's post-run baseline or arrival marker. The date has
// a DRY_RUN# marker too, and now is testNow.
func TestStreamDryRun_StartedDate(t *testing.T) {
	completedAt := testNow().Add(-time.Hour).Format(time.RFC3339)
	for _, tt := range []struct {
		name, schedule, status, date string // the trigger row
		record                       events.DynamoDBEventRecord
		want                         []string
		wantRerun                    bool
	}{
		{name: "trigger sensor, started under the other schedule", schedule: "stream", status: types.TriggerStatusRunning,
			date: testDate, record: sensorRecord(testDate)},
		{name: "trigger sensor, other schedule, past the cutoff", schedule: "stream", status: types.TriggerStatusCompleted,
			date: "2026-02-20", record: sensorRecord("2026-02-20")},
		{name: "trigger sensor, running", schedule: "cron", status: types.TriggerStatusRunning,
			date: testDate, record: sensorRecord(testDate)},
		{name: "trigger sensor, completed: late data", schedule: "cron", status: types.TriggerStatusCompleted,
			date: testDate, record: sensorRecord(testDate), want: []string{string(types.EventLateDataArrival)}, wantRerun: true},
		{name: "post-run sensor, started under the other schedule", schedule: "stream", status: types.TriggerStatusCompleted,
			date: "2026-03-10", record: postRunRecord("count", "120")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := dryRunConfig()
			cfg.PostRun = &types.PostRunConfig{Rules: []types.ValidationRule{{Key: "row-count", Check: types.CheckExists}}, DriftField: "count", WatchWindow: "6h"}
			d, mem, sfnFake, eb := jobWorld(t, cfg)
			pk := types.PipelinePK("p")
			mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": &ddbtypes.AttributeValueMemberS{Value: pk},
				"SK":          &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(tt.schedule, tt.date)},
				"status":      &ddbtypes.AttributeValueMemberS{Value: tt.status},
				"completedAt": &ddbtypes.AttributeValueMemberS{Value: completedAt}})
			if tt.schedule == "cron" {
				mem.Put("joblog", jobRow(tt.date, types.JobEventSuccess))
			}
			seedDryRunMarker(mem, tt.date, "2026-03-01T07:00:00Z")

			if err := handleRecord(context.Background(), d, tt.record); err != nil {
				t.Fatalf("handleRecord: %v", err)
			}

			var got []string
			for _, e := range eb.events {
				got = append(got, e.Type)
			}
			cronRow := mem.Get("control", pk, types.TriggerSK("cron", tt.date))
			if !slices.Equal(got, tt.want) || sfnFake.calls != 0 || (tt.schedule != "cron" && cronRow != nil) {
				t.Errorf("events %v, starts %d, cron trigger row %v; want %v, no start and no new row", got, sfnFake.calls, cronRow, tt.want)
			}
			if arrival := mem.Get("control", pk, types.SensorSK("first-sensor-arrival#"+tt.date)); arrival != nil {
				t.Errorf("first-sensor-arrival row %v, want none", arrival)
			}
			if rerun := mem.Get("control", pk, types.RerunRequestSK("cron", tt.date)) != nil; rerun != tt.wantRerun {
				t.Errorf("rerun request written = %v, want %v", rerun, tt.wantRerun)
			}
			for _, key := range []string{"postrun-baseline#", "postrun-check#"} {
				if row := mem.Get("control", pk, types.SensorSK(key+tt.date)); row != nil {
					t.Errorf("%s row %v, want none", key+tt.date, row)
				}
			}
		})
	}
}

// TestStreamDryRunRerunRequest: a dry-run pipeline's rerun request for a date
// that has not started runs the live checks in order (calendar, budget, circuit
// breaker) and publishes the verdict, but never starts a run or writes a rerun or job
// row. Unless a row gives a reason the request has an empty one, so it counts
// as manual; a late-data or data-drift request skips the circuit breaker,
// and its budget (job.maxDriftReruns) is 2 when unset.
// Unless a row gives a trigger status the date has no trigger row. Unless a row
// says otherwise the "upstream" sensor was last updated at 00:00, before the
// job row (08:00) when there is one, and now is 2026-03-10T13:00:00Z.
// Calendar exclusion is checked on the request's date, not the wall-clock
// date.
func TestStreamDryRunRerunRequest(t *testing.T) {
	const date = "2026-03-10"
	wouldRerun, rejected := string(types.EventDryRunWouldRerun), string(types.EventDryRunRerunRejected)
	tests := []struct {
		name       string
		job        string   // the run's job row event; empty means none
		above      []string // newer job rows the stream-router wrote about reruns and late data
		reruns     []string // the reasons of the date's rerun rows
		reason     string   // the request's reason; empty counts as manual
		trigger    string   // the date's trigger row status; empty means no row
		updatedAt  string   // the sensor's updatedAt; empty means 00:00 as epoch milliseconds
		now        string   // empty means 2026-03-10T13:00:00Z
		tweak      func(*types.PipelineConfig)
		wantType   string
		wantDetail map[string]interface{}
	}{
		{name: "would rerun", job: types.JobEventFail, wantType: wouldRerun,
			wantDetail: map[string]interface{}{"reason": "manual", "circuitBreaker": "passed", "rerunCount": 0.0, "budget": 1.0}},
		{name: "no history", wantType: wouldRerun,
			wantDetail: map[string]interface{}{"reason": "manual", "circuitBreaker": "skipped (no job history)", "rerunCount": 0.0, "budget": 1.0}},
		{name: "excluded", job: types.JobEventFail, wantType: rejected,
			tweak:      func(c *types.PipelineConfig) { c.Schedule.Exclude = &types.ExclusionConfig{Dates: []string{date}} },
			wantDetail: map[string]interface{}{"reason": "excluded by calendar"}},
		{name: "wall clock excluded, request date not (guard)", job: types.JobEventFail, now: "2026-03-11T13:00:00Z", wantType: wouldRerun,
			tweak: func(c *types.PipelineConfig) {
				c.Schedule.Exclude = &types.ExclusionConfig{Dates: []string{"2026-03-11"}}
			},
			wantDetail: map[string]interface{}{"reason": "manual", "circuitBreaker": "passed", "rerunCount": 0.0, "budget": 1.0}},
		{name: "limit", job: types.JobEventFail, wantType: rejected,
			tweak:      func(c *types.PipelineConfig) { zero := 0; c.Job.MaxManualReruns = &zero },
			wantDetail: map[string]interface{}{"reason": "limit exceeded", "rerunCount": 0.0, "budget": 0.0}},
		{name: "date closed at its cutoff", job: types.JobEventFail, trigger: types.TriggerStatusFailedFinal, wantType: wouldRerun,
			wantDetail: map[string]interface{}{"reason": "manual", "circuitBreaker": "passed", "rerunCount": 0.0, "budget": 1.0}},
		{name: "circuit breaker", job: types.JobEventSuccess, wantType: rejected,
			wantDetail: map[string]interface{}{"reason": "circuit breaker", "circuitBreaker": "rejected"}},
		{name: "circuit breaker under a rejected rerun", job: types.JobEventSuccess, above: []string{types.JobEventRerunRejected}, wantType: rejected,
			wantDetail: map[string]interface{}{"reason": "circuit breaker", "circuitBreaker": "rejected"}},
		{name: "late-data skips the circuit breaker", job: types.JobEventSuccess, reason: "late-data", wantType: wouldRerun,
			wantDetail: map[string]interface{}{"reason": "late-data", "circuitBreaker": "skipped (automatic request)", "rerunCount": 0.0, "budget": 2.0}},
		{name: "second drift rerun", job: types.JobEventSuccess, reason: "data-drift", reruns: []string{"late-data"}, wantType: wouldRerun,
			wantDetail: map[string]interface{}{"reason": "data-drift", "circuitBreaker": "skipped (automatic request)", "rerunCount": 1.0, "budget": 2.0}},
		{name: "third drift rerun", job: types.JobEventSuccess, reason: "data-drift", reruns: []string{"late-data", "data-drift"}, wantType: rejected,
			wantDetail: map[string]interface{}{"reason": "limit exceeded", "rerunCount": 2.0, "budget": 2.0}},
		{name: "circuit breaker, fresh RFC3339 sensor", job: types.JobEventSuccess, updatedAt: "2026-03-10T09:00:00Z", wantType: wouldRerun,
			wantDetail: map[string]interface{}{"reason": "manual", "circuitBreaker": "passed", "rerunCount": 0.0, "budget": 1.0}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := dryRunConfig()
			if tt.tweak != nil {
				tt.tweak(&cfg)
			}
			d, mem, sfnFake, eb := jobWorld(t, cfg)
			if tt.trigger != "" {
				row := completedRow(date, "")
				row["status"] = &ddbtypes.AttributeValueMemberS{Value: tt.trigger}
				mem.Put("control", row)
			}
			var wantJobs []string
			if tt.job != "" {
				mem.Put("joblog", map[string]ddbtypes.AttributeValue{
					"PK":    &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
					"SK":    &ddbtypes.AttributeValueMemberS{Value: types.JobSK("cron", date, "1773129600000")},
					"event": &ddbtypes.AttributeValueMemberS{Value: tt.job}})
				wantJobs = []string{tt.job}
			}
			for i, event := range tt.above {
				mem.Put("joblog", map[string]ddbtypes.AttributeValue{
					"PK":    &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
					"SK":    &ddbtypes.AttributeValueMemberS{Value: types.JobSK("cron", date, strconv.Itoa(1773129600001+i))},
					"event": &ddbtypes.AttributeValueMemberS{Value: event}})
				wantJobs = append(wantJobs, event)
			}
			putReruns(mem, tt.reruns...)
			ctx := context.Background()
			if err := d.Store.WriteSensor(ctx, "p", "upstream", map[string]interface{}{"status": "ready", "updatedAt": cmp.Or(tt.updatedAt, "1773100800000")}); err != nil {
				t.Fatal(err)
			}
			now := mustTime(t, cmp.Or(tt.now, "2026-03-10T13:00:00Z"))
			d.NowFunc = func() time.Time { return now }
			record := events.DynamoDBEventRecord{EventName: "INSERT", Change: events.DynamoDBStreamRecord{
				SequenceNumber: "1",
				Keys: map[string]events.DynamoDBAttributeValue{
					"PK": events.NewStringAttribute(types.PipelinePK("p")),
					"SK": events.NewStringAttribute(types.RerunRequestSK("cron", date)),
				},
				NewImage: map[string]events.DynamoDBAttributeValue{"reason": events.NewStringAttribute(tt.reason)},
			}}

			if err := handleRecord(ctx, d, record); err != nil {
				t.Fatalf("handleRecord: %v", err)
			}

			if len(eb.events) != 1 || eb.events[0].Type != tt.wantType || !maps.Equal(eb.events[0].Detail, tt.wantDetail) {
				t.Errorf("events = %+v, want one %s with detail %v", eb.events, tt.wantType, tt.wantDetail)
			}
			if sfnFake.calls != 0 || len(mem.Items("rerun")) != len(tt.reruns) || !slices.Equal(jobEvents(mem), wantJobs) {
				t.Errorf("StartExecution calls %d, rerun rows %d, job rows %v; want 0, %d and %v",
					sfnFake.calls, len(mem.Items("rerun")), jobEvents(mem), len(tt.reruns), wantJobs)
			}
		})
	}
}

// dryRunEvent is a published event's type and detail.
func dryRunEvent(typ types.EventDetailType, detail map[string]interface{}) publishedEvent {
	return publishedEvent{Type: string(typ), Detail: detail}
}

// sameEvents reports whether got has want's types and details, in order.
func sameEvents(got, want []publishedEvent) bool {
	return slices.EqualFunc(got, want, func(g, w publishedEvent) bool {
		return g.Type == w.Type && maps.Equal(g.Detail, w.Detail)
	})
}

// dryRunMarkerAt is the triggeredAt of pipeline p's DRY_RUN# marker for date,
// or "" when there is none.
func dryRunMarkerAt(mem *storetest.Mem, date string) string {
	row := mem.Get("control", types.PipelinePK("p"), types.DryRunSK("cron", date))
	if row == nil {
		return ""
	}
	return row["data"].(*ddbtypes.AttributeValueMemberM).Value["triggeredAt"].(*ddbtypes.AttributeValueMemberS).Value
}

// seedDryRunMarker writes pipeline p's DRY_RUN# marker for date.
func seedDryRunMarker(mem *storetest.Mem, date, triggeredAt string) {
	mem.Put("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
		"SK": &ddbtypes.AttributeValueMemberS{Value: types.DryRunSK("cron", date)},
		"data": &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{
			"triggeredAt": &ddbtypes.AttributeValueMemberS{Value: triggeredAt}}},
	})
}

// TestStreamDryRunTrigger: a ready trigger sensor on a dry-run pipeline
// publishes what the live path would do (trigger, SLA projection, baseline
// capture, late data) and records a DRY_RUN# marker, but never starts a run
// or writes a TRIGGER or job row. The "upstream" sensor is ready and the
// "audit-result" sensor holds sensor_count 500. Now is 2026-03-11T01:15:00Z
// unless a row says otherwise. When the trigger condition matches on a date
// with no marker, before the cutoff, the dry run records the first sensor
// arrival in its own dry-run-first-sensor-arrival row, before the rules are
// evaluated, unless one is stored; it never writes the live
// first-sensor-arrival row. A relative SLA (sla.maxDuration 2h) starts at the
// recorded arrival, or at the trigger time when none is stored.
func TestStreamDryRunTrigger(t *testing.T) {
	const date, at = "2026-03-11", "2026-03-11T01:15:00Z"
	wouldTrigger := dryRunEvent(types.EventDryRunWouldTrigger, map[string]interface{}{"triggeredAt": at, "rulesEvaluated": 1.0})
	sla := func(deadline string, offset int) func(*types.PipelineConfig) {
		return func(c *types.PipelineConfig) {
			c.SLA = &types.SLAConfig{Deadline: deadline, DeadlineDayOffset: offset, ExpectedDuration: "30m"}
		}
	}
	projection := func(triggeredAt, estimated, deadline string, margin float64, status string) []publishedEvent {
		return []publishedEvent{
			dryRunEvent(types.EventDryRunWouldTrigger, map[string]interface{}{"triggeredAt": triggeredAt, "rulesEvaluated": 1.0}),
			dryRunEvent(types.EventDryRunSLAProjection, map[string]interface{}{"triggeredAt": triggeredAt,
				"estimatedCompletion": estimated, "expectedDuration": "30m", "deadline": deadline, "marginSeconds": margin, "status": status}),
			dryRunEvent(types.EventDryRunCompleted, map[string]interface{}{"triggeredAt": triggeredAt,
				"slaStatus": status, "estimatedCompletion": estimated, "deadline": deadline}),
		}
	}
	relSLA := func(deadline string) func(*types.PipelineConfig) {
		return func(c *types.PipelineConfig) {
			c.SLA = &types.SLAConfig{Deadline: deadline, MaxDuration: "2h", ExpectedDuration: "30m"}
		}
	}
	// relProjection is projection for a relative SLA that started at arrival.
	relProjection := func(triggeredAt, estimated, arrival, deadline string, margin float64, status string) []publishedEvent {
		return []publishedEvent{
			dryRunEvent(types.EventDryRunWouldTrigger, map[string]interface{}{"triggeredAt": triggeredAt, "rulesEvaluated": 1.0}),
			dryRunEvent(types.EventDryRunSLAProjection, map[string]interface{}{"triggeredAt": triggeredAt,
				"estimatedCompletion": estimated, "expectedDuration": "30m", "maxDuration": "2h",
				"sensorArrivalAt": arrival, "deadline": deadline, "marginSeconds": margin, "status": status}),
			dryRunEvent(types.EventDryRunCompleted, map[string]interface{}{"triggeredAt": triggeredAt,
				"slaStatus": status, "estimatedCompletion": estimated, "deadline": deadline}),
		}
	}
	// relNoVerdict is projection for a relative SLA whose breach time cannot
	// be computed.
	relNoVerdict := []publishedEvent{wouldTrigger,
		dryRunEvent(types.EventDryRunSLAProjection, map[string]interface{}{"triggeredAt": at,
			"estimatedCompletion": "2026-03-11T01:45:00Z", "expectedDuration": "30m", "maxDuration": "2h", "status": "n/a"}),
		dryRunEvent(types.EventDryRunCompleted, map[string]interface{}{"triggeredAt": at,
			"slaStatus": "n/a", "estimatedCompletion": "2026-03-11T01:45:00Z"}),
	}
	// noVerdict is projection for a run date the deadline does not fit.
	noVerdict := []publishedEvent{wouldTrigger,
		dryRunEvent(types.EventDryRunSLAProjection, map[string]interface{}{"triggeredAt": at,
			"estimatedCompletion": "2026-03-11T01:45:00Z", "expectedDuration": "30m", "status": "n/a"}),
		dryRunEvent(types.EventDryRunCompleted, map[string]interface{}{"triggeredAt": at,
			"slaStatus": "n/a", "estimatedCompletion": "2026-03-11T01:45:00Z"}),
	}
	tests := []struct {
		name         string
		hour         string // the sensor's hour, for an hourly run date; empty means a daily one
		now          string // empty means 2026-03-11T01:15:00Z
		marker       string // a seeded DRY_RUN# marker's triggeredAt; empty means none
		lostRace     bool   // the marker read misses the seeded marker, as when another write lands first
		arrival      string // a stored first sensor arrival's arrivedAt; empty means none
		arrivalFails bool   // reading the first sensor arrival fails
		writeFails   bool   // recording the first sensor arrival fails
		pastCutoff   bool   // the cutoff (01:00) has passed, so no arrival is recorded
		firstMatch   string // the trigger sensor first matched then, before the stored "upstream" sensor (the rule's key) existed
		tweak        func(*types.PipelineConfig)
		wantEvents   []publishedEvent
		wantMarker   string // the marker's triggeredAt afterwards; empty means none
		wantBaseline map[string]interface{}
	}{
		{name: "would trigger", wantMarker: at, wantEvents: []publishedEvent{wouldTrigger,
			dryRunEvent(types.EventDryRunCompleted, map[string]interface{}{"triggeredAt": at, "slaStatus": "n/a"})}},
		{name: "late data", marker: at, now: "2026-03-11T01:30:00Z", wantMarker: at, wantEvents: []publishedEvent{
			dryRunEvent(types.EventDryRunLateData, map[string]interface{}{"triggeredAt": at, "lateBy": "15m0s"})}},
		{name: "marker written by another event first", marker: "2026-03-11T01:10:00Z", lostRace: true, wantMarker: "2026-03-11T01:10:00Z"},
		{name: "validation not met", tweak: func(c *types.PipelineConfig) {
			c.Validation.Rules = append(c.Validation.Rules, types.ValidationRule{Key: "other-required-sensor", Check: types.CheckExists})
		}},
		{name: "rule sensor for another date", tweak: func(c *types.PipelineConfig) {
			c.Validation.Rules = append(c.Validation.Rules, types.ValidationRule{Key: "yesterday", Check: types.CheckExists})
		}},
		{name: "captures baseline", wantMarker: at,
			tweak: func(c *types.PipelineConfig) {
				c.PostRun = &types.PostRunConfig{Rules: []types.ValidationRule{{Key: "audit-result", Check: types.CheckExists}}}
			},
			wantEvents: []publishedEvent{dryRunEvent(types.EventPostRunBaselineCaptured, nil), wouldTrigger,
				dryRunEvent(types.EventDryRunCompleted, map[string]interface{}{"triggeredAt": at, "slaStatus": "n/a"})},
			wantBaseline: map[string]interface{}{"audit-result": map[string]interface{}{"sensor_count": 500.0, "date": date}}},
		{name: "SLA met", tweak: sla("08:00", 0), wantMarker: at,
			wantEvents: projection(at, "2026-03-11T01:45:00Z", "2026-03-11T08:00:00Z", 22500, "met")},
		{name: "SLA breach", now: "2026-03-11T01:50:00Z", tweak: sla("02:00", 0), wantMarker: "2026-03-11T01:50:00Z",
			wantEvents: projection("2026-03-11T01:50:00Z", "2026-03-11T02:20:00Z", "2026-03-11T02:00:00Z", -1200, "breach")},
		{name: "SLA deadline a day later", tweak: sla("08:00", 1), wantMarker: at,
			wantEvents: projection(at, "2026-03-11T01:45:00Z", "2026-03-12T08:00:00Z", 108900, "met")},
		{name: "hourly SLA deadline, daily date", tweak: sla(":30", 0), wantMarker: at, wantEvents: noVerdict},
		{name: "daily SLA deadline, hourly date", hour: "00", tweak: sla("08:00", 0), wantMarker: at, wantEvents: noVerdict},
		{name: "relative SLA met, arrival at the trigger", tweak: relSLA(""), wantMarker: at,
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", at, "2026-03-11T03:15:00Z", 5400, "met")},
		{name: "relative SLA met, earlier arrival kept", arrival: "2026-03-11T00:15:00Z", tweak: relSLA(""), wantMarker: at,
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", "2026-03-11T00:15:00Z", "2026-03-11T02:15:00Z", 1800, "met")},
		{name: "relative SLA breach, earlier arrival kept", arrival: "2026-03-10T23:00:00Z", tweak: relSLA(""), wantMarker: at,
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", "2026-03-10T23:00:00Z", "2026-03-11T01:00:00Z", -2700, "breach")},
		{name: "relative SLA, hourly date", hour: "00", arrival: "2026-03-11T00:15:00Z", tweak: relSLA(""), wantMarker: at,
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", "2026-03-11T00:15:00Z", "2026-03-11T02:15:00Z", 1800, "met")},
		{name: "both SLAs, relative breach earlier", tweak: relSLA("08:00"), wantMarker: at,
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", at, "2026-03-11T03:15:00Z", 5400, "met")},
		{name: "both SLAs, deadline earlier", tweak: relSLA("02:00"), wantMarker: at,
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", at, "2026-03-11T02:00:00Z", 900, "met")},
		{name: "both SLAs, daily deadline, hourly date", hour: "00", tweak: relSLA("08:00"), wantMarker: at,
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", at, "2026-03-11T03:15:00Z", 5400, "met")},
		{name: "relative SLA breach, rules pass 3h after the trigger sensor", firstMatch: at, now: "2026-03-11T04:15:00Z",
			tweak: relSLA(""), wantMarker: "2026-03-11T04:15:00Z",
			wantEvents: relProjection("2026-03-11T04:15:00Z", "2026-03-11T04:45:00Z", at, "2026-03-11T03:15:00Z", -5400, "breach")},
		{name: "relative SLA, arrival write fails, trigger time used", writeFails: true, tweak: relSLA(""), wantMarker: at,
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", at, "2026-03-11T03:15:00Z", 5400, "met")},
		{name: "relative SLA, past the cutoff, trigger time used", pastCutoff: true, wantMarker: at,
			tweak: func(c *types.PipelineConfig) {
				relSLA("")(c)
				c.Schedule.Trigger.Cutoff, c.Schedule.Trigger.CutoffDayOffset = "01:00", 0
			},
			wantEvents: relProjection(at, "2026-03-11T01:45:00Z", at, "2026-03-11T03:15:00Z", 5400, "met")},
		{name: "relative SLA, arrival read fails", arrivalFails: true, tweak: relSLA(""), wantMarker: at, wantEvents: relNoVerdict},
		{name: "both SLAs, arrival read fails", arrivalFails: true, tweak: relSLA("08:00"), wantMarker: at, wantEvents: relNoVerdict},
		{name: "relative SLA, recorded arrival not a time", arrival: "yesterday", tweak: relSLA(""), wantMarker: at, wantEvents: relNoVerdict},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			runDate := date
			sensor := map[string]events.DynamoDBAttributeValue{
				"status": events.NewStringAttribute("ready"), "date": events.NewStringAttribute(date)}
			if tt.hour != "" {
				runDate += "T" + tt.hour
				sensor["hour"] = events.NewStringAttribute(tt.hour)
			}
			cfg := types.PipelineConfig{
				Pipeline:   types.PipelineIdentity{ID: "p"},
				DryRun:     true,
				Schedule:   types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}},
				Validation: types.ValidationConfig{Trigger: "ALL", Rules: []types.ValidationRule{{Key: "upstream", Check: types.CheckExists}}},
				Job:        types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
			}
			if tt.tweak != nil {
				tt.tweak(&cfg)
			}
			d, mem, sfnFake, eb := jobWorld(t, cfg)
			ctx := context.Background()
			seeded := map[string]map[string]interface{}{"upstream": {"status": "ready", "date": date}, "audit-result": {"sensor_count": 500, "date": date},
				"yesterday": {"date": "2026-03-10"}}
			if tt.firstMatch != "" {
				delete(seeded, "upstream")
			}
			for key, data := range seeded {
				if err := d.Store.WriteSensor(ctx, "p", key, data); err != nil {
					t.Fatal(err)
				}
			}
			if tt.marker != "" {
				seedDryRunMarker(mem, runDate, tt.marker)
			}
			arrivalKey := "dry-run-first-sensor-arrival#" + runDate
			var wantArrival map[string]interface{}
			if tt.arrival != "" {
				wantArrival = map[string]interface{}{"arrivedAt": tt.arrival}
				if err := d.Store.WriteSensor(ctx, "p", arrivalKey, wantArrival); err != nil {
					t.Fatal(err)
				}
			} else if !tt.writeFails && !tt.pastCutoff && (tt.marker == "" || tt.lostRace) {
				wantArrival = map[string]interface{}{"arrivedAt": cmp.Or(tt.firstMatch, tt.now, at)}
			}
			fake := d.Store.Client.(*storetest.FakeDynamo)
			get := fake.GetItemFn
			fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
				switch in.Key["SK"].(*ddbtypes.AttributeValueMemberS).Value {
				case types.DryRunSK("cron", runDate):
					if tt.lostRace {
						return &dynamodb.GetItemOutput{}, nil
					}
				case types.SensorSK(arrivalKey):
					if tt.arrivalFails {
						return nil, errors.New("read failed")
					}
				}
				return get(ctx, in)
			}
			put := fake.PutItemFn
			fake.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
				if tt.writeFails && in.Item["SK"].(*ddbtypes.AttributeValueMemberS).Value == types.SensorSK(arrivalKey) {
					return nil, errors.New("write failed")
				}
				return put(ctx, in)
			}
			now := mustTime(t, cmp.Or(tt.firstMatch, tt.now, at))
			d.NowFunc = func() time.Time { return now }
			if tt.firstMatch != "" {
				if err := handleRecord(ctx, d, sensorRecordWith("upstream", sensor)); err != nil {
					t.Fatalf("first handleRecord: %v", err)
				}
				if len(eb.events) != 0 {
					t.Fatalf("events before the rules pass = %+v, want none", eb.events)
				}
				if err := d.Store.WriteSensor(ctx, "p", "upstream", map[string]interface{}{"status": "ready", "date": date}); err != nil {
					t.Fatal(err)
				}
				now = mustTime(t, cmp.Or(tt.now, at))
			}

			if err := handleRecord(ctx, d, sensorRecordWith("upstream", sensor)); err != nil {
				t.Fatalf("handleRecord: %v", err)
			}

			if !sameEvents(eb.events, tt.wantEvents) {
				t.Errorf("events = %+v, want %+v", eb.events, tt.wantEvents)
			}
			if got := dryRunMarkerAt(mem, runDate); got != tt.wantMarker {
				t.Errorf("dry-run marker triggeredAt = %q, want %q", got, tt.wantMarker)
			}
			baseline, err := d.Store.GetSensorData(ctx, "p", "postrun-baseline#"+runDate)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(baseline, tt.wantBaseline) {
				t.Errorf("baseline = %v, want %v", baseline, tt.wantBaseline)
			}
			fake.GetItemFn, fake.PutItemFn = get, put
			arrival, err := d.Store.GetSensorData(ctx, "p", arrivalKey)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(arrival, wantArrival) {
				t.Errorf("first sensor arrival = %v, want %v", arrival, wantArrival)
			}
			if live := mem.Get("control", types.PipelinePK("p"), types.SensorSK("first-sensor-arrival#"+runDate)); live != nil {
				t.Errorf("live first-sensor-arrival row = %v, want none", live)
			}
			trigger := mem.Get("control", types.PipelinePK("p"), types.TriggerSK("cron", runDate))
			if sfnFake.calls != 0 || trigger != nil || len(jobEvents(mem)) != 0 {
				t.Errorf("StartExecution calls %d, trigger row %v, job rows %v; want 0, none and none",
					sfnFake.calls, trigger, jobEvents(mem))
			}
		})
	}
}

// TestStreamDryRunTriggerNoSLABreachTime: with no breach time the SLA
// projection is "n/a", not "met": an sla block with expectedDuration but
// neither deadline nor maxDuration, or a deadline whose breach cannot be
// computed. Validation rejects both, so only a config read without validation
// has one, and the handler is called directly.
func TestStreamDryRunTriggerNoSLABreachTime(t *testing.T) {
	const date, at = "2026-03-11", "2026-03-11T01:15:00Z"
	for name, sla := range map[string]*types.SLAConfig{
		"neither deadline nor maxDuration": {ExpectedDuration: "30m"},
		"deadline in an unknown timezone":  {Deadline: "08:00", ExpectedDuration: "30m", Timezone: "Nowhere/Unknown"},
	} {
		t.Run(name, func(t *testing.T) {
			cfg := types.PipelineConfig{
				Pipeline:   types.PipelineIdentity{ID: "p"},
				DryRun:     true,
				Validation: types.ValidationConfig{Trigger: "ALL", Rules: []types.ValidationRule{{Key: "upstream", Check: types.CheckExists}}},
				SLA:        sla,
			}
			d, _, _, eb := jobWorld(t, cfg)
			ctx := context.Background()
			if err := d.Store.WriteSensor(ctx, "p", "upstream", map[string]interface{}{"status": "ready", "date": date}); err != nil {
				t.Fatal(err)
			}

			if err := handleDryRunTrigger(ctx, d, &cfg, "p", "stream", date, mustTime(t, at)); err != nil {
				t.Fatalf("handleDryRunTrigger: %v", err)
			}

			want := []publishedEvent{
				dryRunEvent(types.EventDryRunWouldTrigger, map[string]interface{}{"triggeredAt": at, "rulesEvaluated": 1.0}),
				dryRunEvent(types.EventDryRunSLAProjection, map[string]interface{}{"triggeredAt": at,
					"estimatedCompletion": "2026-03-11T01:45:00Z", "expectedDuration": "30m", "status": "n/a"}),
				dryRunEvent(types.EventDryRunCompleted, map[string]interface{}{"triggeredAt": at,
					"slaStatus": "n/a", "estimatedCompletion": "2026-03-11T01:45:00Z"}),
			}
			if !sameEvents(eb.events, want) {
				t.Errorf("events = %+v, want %+v", eb.events, want)
			}
		})
	}
}

// TestStreamDryRunPostRunSensor: a post-run sensor on a dry-run pipeline
// reports drift against the baseline once the dry run would have triggered
// (its DRY_RUN# marker exists), and never starts a run or writes a rerun
// request. The baseline holds sensor_count 500 for 2026-03-11, the sensor's
// date. The wall clock is a day later, so the run date must come from the
// sensor.
func TestStreamDryRunPostRunSensor(t *testing.T) {
	const date = "2026-03-11"
	tests := []struct {
		name       string
		noMarker   bool
		count      string
		wantEvents []publishedEvent
	}{
		{name: "drift", count: "520", wantEvents: []publishedEvent{dryRunEvent(types.EventDryRunDrift, map[string]interface{}{
			"previousCount": 500.0, "currentCount": 520.0, "delta": 20.0, "driftThreshold": 0.0,
			"driftField": "sensor_count", "sensorKey": "audit-result"})}},
		{name: "no drift", count: "500"},
		{name: "no marker", noMarker: true, count: "520"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, sfnFake, eb := jobWorld(t, types.PipelineConfig{
				Pipeline: types.PipelineIdentity{ID: "p"},
				DryRun:   true,
				Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}},
				Job:      types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
				PostRun:  &types.PostRunConfig{Rules: []types.ValidationRule{{Key: "audit-result", Check: types.CheckExists}}},
			})
			ctx := context.Background()
			if err := d.Store.WriteSensor(ctx, "p", "postrun-baseline#"+date, map[string]interface{}{
				"audit-result": map[string]interface{}{"sensor_count": 500}}); err != nil {
				t.Fatal(err)
			}
			if !tt.noMarker {
				seedDryRunMarker(mem, date, "2026-03-11T01:15:00Z")
			}
			now := mustTime(t, "2026-03-12T01:15:00Z")
			d.NowFunc = func() time.Time { return now }
			record := sensorRecordWith("audit-result", map[string]events.DynamoDBAttributeValue{
				"sensor_count": events.NewNumberAttribute(tt.count), "date": events.NewStringAttribute(date)})

			if err := handleRecord(ctx, d, record); err != nil {
				t.Fatalf("handleRecord: %v", err)
			}

			if !sameEvents(eb.events, tt.wantEvents) {
				t.Errorf("events = %+v, want %+v", eb.events, tt.wantEvents)
			}
			rerun := mem.Get("control", types.PipelinePK("p"), types.RerunRequestSK("cron", date))
			if sfnFake.calls != 0 || rerun != nil || len(jobEvents(mem)) != 0 {
				t.Errorf("StartExecution calls %d, rerun request %v, job rows %v; want 0, none and none",
					sfnFake.calls, rerun, jobEvents(mem))
			}
		})
	}
}

// TestStreamDryRunPostRunSensor_FirstWriteSeeds: on a dry-run pipeline with no
// baseline row, a post-run sensor written before the DRY_RUN# marker exists
// is ignored. Its first write after the marker publishes nothing and becomes
// the baseline entry, so a later changed count reports DRY_RUN_DRIFT against
// it, as a live pipeline would report POST_RUN_DRIFT.
func TestStreamDryRunPostRunSensor_FirstWriteSeeds(t *testing.T) {
	const date = "2026-03-11"
	d, mem, sfnFake, eb := jobWorld(t, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "p"},
		DryRun:   true,
		Schedule: types.ScheduleConfig{Cron: "0 6 * * *", Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}},
		Job:      types.JobConfig{Type: types.TriggerHTTP, Config: httpJobConfig},
		PostRun:  &types.PostRunConfig{Rules: []types.ValidationRule{{Key: "audit-result", Check: types.CheckExists}}},
	})
	ctx := context.Background()
	now := mustTime(t, "2026-03-12T01:15:00Z")
	d.NowFunc = func() time.Time { return now }
	write := func(count string) {
		t.Helper()
		record := sensorRecordWith("audit-result", map[string]events.DynamoDBAttributeValue{
			"sensor_count": events.NewNumberAttribute(count), "date": events.NewStringAttribute(date)})
		if err := handleRecord(ctx, d, record); err != nil {
			t.Fatalf("handleRecord(%s): %v", count, err)
		}
	}

	write("400")
	if b := baselineEntries(t, d, date); b != nil || len(eb.events) != 0 {
		t.Fatalf("before the marker: baseline %v, events %+v; want none and none", b, eb.events)
	}

	seedDryRunMarker(mem, date, "2026-03-11T01:15:00Z")
	write("500")
	wantEntry := map[string]interface{}{"sensor_count": 500.0, "date": date, seededField: true}
	if got := baselineEntries(t, d, date)["audit-result"]; !reflect.DeepEqual(got, wantEntry) || len(eb.events) != 0 {
		t.Fatalf("first write: baseline entry %v, events %+v; want %v and none", got, eb.events, wantEntry)
	}

	write("520")
	want := []publishedEvent{dryRunEvent(types.EventDryRunDrift, map[string]interface{}{
		"previousCount": 500.0, "currentCount": 520.0, "delta": 20.0, "driftThreshold": 0.0,
		"driftField": "sensor_count", "sensorKey": "audit-result"})}
	if !sameEvents(eb.events, want) {
		t.Errorf("events = %+v, want %+v", eb.events, want)
	}
	rerun := mem.Get("control", types.PipelinePK("p"), types.RerunRequestSK("cron", date))
	if sfnFake.calls != 0 || rerun != nil {
		t.Errorf("StartExecution calls %d, rerun request %v; want 0 and none", sfnFake.calls, rerun)
	}
}
