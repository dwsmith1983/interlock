package watchdog

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// remindCase is pipeline p at level, under levels (critical 10m and high 30m
// when empty) or a raw mapping row, with one open eventType row
// (SCHEDULE_MISSED when empty) for 2026-11-30 first seen and last sent at 08:00
// with count 1, and its flags. failMapping fails every mapping read but the
// config load's.
type remindCase struct {
	name, level, levels, eventType, mapping                         string
	rejected, running, failRead, failPublish, failMapping, failMark bool
	failStopDelete                                                  bool // fails each breaker row delete
}

// start wires the case; its pass runs sendReminders at hh:mm:ss on 2026-11-30.
func (c remindCase) start(t *testing.T) (pass func(at string) ([]types.InterlockEvent, error), s *store.Store) {
	t.Helper()
	d, rec, mem := reminderDeps(t)
	levels := cmp.Or(c.levels, `"critical":{"reminder":"10m"},"high":{"reminder":"30m"}`)
	putMapping(mem, cmp.Or(c.mapping, fmt.Sprintf(`{"pipelines":{"p":{"criticality":%q}},"levels":{%s}}`, c.level, levels)))
	putConfig(t, mem, "p", nil)
	if c.rejected {
		mem.Put("control", storetest.ConfigRow(types.PipelinePK("p"), `{"pipeline":{"id":"p"}}`))
	}
	if c.running {
		must(t, d.Store.SetTriggerStatus(context.Background(), "p", "cron", "2026-11-30", types.TriggerStatusRunning))
	}
	row := sItem("PK", types.PipelinePK("p"), "SK", types.ProblemSK("2026-11-30", cmp.Or(c.eventType, "SCHEDULE_MISSED")),
		"schedule", "cron", "firstSeen", "2026-11-30T08:00:00Z", "lastSent", "2026-11-30T08:00:00Z", types.LiveAttr, types.LiveProblem)
	row["count"] = &ddbtypes.AttributeValueMemberN{Value: "1"}
	mem.Put("control", row)
	fake := d.Store.Client.(*storetest.FakeDynamo)
	memGet, memUpdate, mappingReads := fake.GetItemFn, fake.UpdateItemFn, 0
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		sk := skOf(in.Key)
		if sk == types.MappingSK {
			mappingReads++
		}
		if c.failRead && sk == types.TriggerSK("cron", "2026-11-30") || c.failMapping && sk == types.MappingSK && mappingReads > 1 {
			return nil, errThrottled
		}
		return memGet(ctx, in)
	}
	fake.UpdateItemFn = func(ctx context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
		if c.failMark {
			return nil, errThrottled
		}
		return memUpdate(ctx, in)
	}
	memDelete := fake.DeleteItemFn
	fake.DeleteItemFn = func(ctx context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
		if c.failStopDelete && strings.HasPrefix(skOf(in.Key), "STOP_REMINDERS#") {
			return nil, errThrottled
		}
		return memDelete(ctx, in)
	}
	if c.failPublish {
		rec.failEvents = 1
	}
	var clock time.Time
	d.NowFunc = func() time.Time { return clock }
	return func(at string) ([]types.InterlockEvent, error) {
		clock, _ = time.Parse(time.RFC3339, "2026-11-30T"+at+"Z")
		rec.events, rec.details = nil, nil
		err := sendReminders(context.Background(), d)
		if slices.ContainsFunc(rec.events, func(typ string) bool {
			return typ != string(types.EventAlertReminder) && typ != string(types.EventRemindersStopped)
		}) {
			t.Errorf("published %v, want only ALERT_REMINDER and REMINDERS_STOPPED", rec.events)
		}
		return rec.details, err
	}, d.Store
}

// problemRows is each PROBLEM# row left, as "<type> <lastSent hh:mm:ss> <count>".
func problemRows(t *testing.T, s *store.Store) (rows []string) {
	problems, err := s.ListOpenProblems(context.Background())
	must(t, err)
	for _, p := range problems {
		rows = append(rows, fmt.Sprintf("%s %s %d", p.Type, p.LastSent[11:19], p.Count))
	}
	return rows
}

// TestSendReminders_Interval: a critical (10m) row reminds once its interval
// passed since the last send, numbering each reminder and bumping the row.
func TestSendReminders_Interval(t *testing.T) {
	pass, s := remindCase{level: "critical"}.start(t)
	for _, step := range []struct { // reminder 0: no event
		at, openFor, row string
		reminder         int
	}{
		{"08:05:00", "", "08:00:00 1", 0}, {"08:10:00", "10m", "08:10:00 2", 1}, {"08:15:00", "", "08:10:00 2", 0}, {"08:20:00", "20m", "08:20:00 3", 2},
	} {
		got, err := pass(step.at)
		must(t, err)
		var sent, want []string
		for _, e := range got {
			sent = append(sent, fmt.Sprintf("%s %s %s %v %s | %s | %s", e.PipelineID, e.ScheduleID, e.Date, e.Detail, e.ProblemKey, e.Summary, e.Message))
		}
		if step.reminder > 0 {
			want = []string{fmt.Sprintf("p cron 2026-11-30 map[firstSeen:2026-11-30T08:00:00Z openFor:%[1]s problemType:SCHEDULE_MISSED reminder:%[2]d] "+
				"p#2026-11-30#SCHEDULE_MISSED | CRITICAL p SCHEDULE_MISSED 2026-11-30 (open %[1]s, reminder %[2]d) key=p#2026-11-30#SCHEDULE_MISSED | "+
				"SCHEDULE_MISSED open %[1]s, reminder %[2]d", step.openFor, step.reminder)}
		}
		if rows := problemRows(t, s); !slices.Equal(sent, want) || !slices.Equal(rows, []string{"SCHEDULE_MISSED " + step.row}) {
			t.Errorf("%s: published %q, rows %v; want %q and only %s", step.at, sent, rows, want, step.row)
		}
	}
}

// TestSendReminders_Cases: one pass for each level, flag and failure; a pass
// that sends nothing leaves the row as it was.
func TestSendReminders_Cases(t *testing.T) {
	const missed = "SCHEDULE_MISSED 2026-11-30 (open %s, reminder 1) key=p#2026-11-30#SCHEDULE_MISSED"
	for _, tt := range []struct {
		remindCase
		at, want string // want: the summary, or none
	}{
		{remindCase{name: "high before 30m", level: "high"}, "08:20:00", ""},
		{remindCase{name: "high at 30m", level: "high"}, "08:30:00", "HIGH p " + fmt.Sprintf(missed, "30m")},
		{remindCase{name: "critical before the grace", level: "critical"}, "08:08:30", ""},
		{remindCase{name: "critical within the grace", level: "critical"}, "08:09:30", "CRITICAL p " + fmt.Sprintf(missed, "9m")},
		{remindCase{name: "critical set to 20m", level: "critical", levels: `"critical":{"reminder":"20m"}`}, "08:10:00", ""},
		{remindCase{name: "no entry for the level", level: "low"}, "08:05:00", "LOW p " + fmt.Sprintf(missed, "5m")},
		{remindCase{name: "mapping does not decode", mapping: "{"}, "08:05:00", "CRITICAL p " + fmt.Sprintf(missed, "5m")},
		{remindCase{name: "mapping read fails", mapping: "{", failMapping: true}, "08:10:00", ""},
		{remindCase{name: "rejected config", level: "critical", rejected: true}, "08:10:00", "CRITICAL p " + fmt.Sprintf(missed, "10m")},
		{remindCase{name: "retries exhausted, rerun running", level: "critical", eventType: "RETRY_EXHAUSTED", running: true}, "08:10:00",
			"CRITICAL p RETRY_EXHAUSTED 2026-11-30 (open 10m, reminder 1, rerun in progress) key=p#2026-11-30#RETRY_EXHAUSTED"},
		{remindCase{name: "outcome unknown, rerun running", level: "critical", eventType: "JOB_OUTCOME_UNKNOWN", running: true}, "08:10:00",
			"CRITICAL p JOB_OUTCOME_UNKNOWN 2026-11-30 (open 10m, reminder 1, rerun in progress) key=p#2026-11-30#JOB_OUTCOME_UNKNOWN"},
		{remindCase{name: "sla breach, run running", level: "critical", eventType: "SLA_BREACH", running: true}, "08:10:00",
			"CRITICAL p SLA_BREACH 2026-11-30 (open 10m, reminder 1) key=p#2026-11-30#SLA_BREACH"},
		{remindCase{name: "publish fails", level: "critical", failPublish: true}, "08:10:00", ""},
		{remindCase{name: "mark fails", level: "critical", failMark: true}, "08:10:00", "CRITICAL p " + fmt.Sprintf(missed, "10m")},
		{remindCase{name: "trigger read fails", level: "critical", failRead: true}, "08:10:00", ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pass, s := tt.start(t)
			got, err := pass(tt.at)
			if (err != nil) != (tt.failPublish || tt.failMapping) {
				t.Errorf("err = %v, want one only when the publish or the mapping read fails", err)
			}
			var sent []string
			for _, e := range got {
				if strings.Contains(e.Summary, "rerun in progress") != strings.HasSuffix(e.Message, ", rerun in progress") {
					t.Errorf("summary %q and message %q disagree on the rerun", e.Summary, e.Message)
				}
				sent = append(sent, e.Summary)
			}
			row := cmp.Or(tt.eventType, "SCHEDULE_MISSED") + " 08:00:00 1"
			if tt.want != "" && !tt.failMark {
				row = cmp.Or(tt.eventType, "SCHEDULE_MISSED") + " " + tt.at + " 2"
			}
			if want := slices.DeleteFunc([]string{tt.want}, func(s string) bool { return s == "" }); !slices.Equal(sent, want) ||
				!slices.Equal(problemRows(t, s), []string{row}) {
				t.Errorf("published %q, rows %v; want %q and only %s", sent, problemRows(t, s), want, row)
			}
			if !tt.failMark {
				return
			}
			if again, err := pass("08:20:00"); err != nil || len(again) != 1 || again[0].Detail["reminder"] != float64(1) {
				t.Errorf("next pass after a failed mark = %+v, %v, want reminder 1 again", again, err)
			}
		})
	}
}

// TestSendReminders_Breaker: a STOP_REMINDERS# row for the due problem stops
// its reminders with one REMINDERS_STOPPED and sets the row's stoppedAt; one
// for another type changes nothing. Deleting the breaker resumes the reminders,
// a problem that clears takes its breaker with it, and a failed publish is
// returned and leaves the row unstopped.
func TestSendReminders_Breaker(t *testing.T) {
	const (
		missed = "CRITICAL p SCHEDULE_MISSED 2026-11-30 "
		key    = " key=p#2026-11-30#SCHEDULE_MISSED | SCHEDULE_MISSED "
		seen   = "firstSeen:2026-11-30T08:00:00Z"
		byWhy  = missed + "(reminders stopped by jsmith)" + key + "reminders stopped by jsmith: vendor feed retired | map[by:jsmith " + seen +
			" problemType:SCHEDULE_MISSED why:vendor feed retired]"
		bare = missed + "(reminders stopped)" + key + "reminders stopped | map[" + seen + " problemType:SCHEDULE_MISSED]"
		at   = "2026-11-30T08:10:00Z"
	)
	remind := func(openFor string) string {
		return fmt.Sprintf("%[1]s(open %[2]s, reminder 1)%[3]sopen %[2]s, reminder 1 | map[%[4]s openFor:%[2]s problemType:SCHEDULE_MISSED reminder:1]",
			missed, openFor, key, seen)
	}
	type pass struct {
		before, at string // before: "unstop" deletes the breaker row, "complete" completes the run
		err        string // part of the error the pass returns, or none
		want       []string
		stoppedAt  string // the problem row's after the pass, or gone
		hasStop    bool   // the breaker row is left
	}
	for _, tt := range []struct {
		name   string
		c      remindCase
		stop   []string // the breaker's type, then its attributes
		passes []pass
	}{
		{"by and why", remindCase{level: "critical"}, []string{"SCHEDULE_MISSED", "by", "jsmith", "why", "vendor feed retired"},
			[]pass{{at: "08:10:00", want: []string{byWhy}, stoppedAt: at, hasStop: true}, {at: "08:20:00", stoppedAt: at, hasStop: true}}},
		{"neither by nor why", remindCase{level: "critical"}, []string{"SCHEDULE_MISSED"},
			[]pass{{at: "08:10:00", want: []string{bare}, stoppedAt: at, hasStop: true}}},
		{"another type", remindCase{level: "critical"}, []string{"RETRY_EXHAUSTED", "by", "jsmith"},
			[]pass{{at: "08:10:00", want: []string{remind("10m")}, hasStop: true}}},
		{"breaker deleted", remindCase{level: "critical"}, []string{"SCHEDULE_MISSED"},
			[]pass{{at: "08:10:00", want: []string{bare}, stoppedAt: at, hasStop: true}, {before: "unstop", at: "08:20:00", want: []string{remind("20m")}}}},
		{"cleared while stopped", remindCase{level: "critical"}, []string{"SCHEDULE_MISSED"},
			[]pass{{at: "08:10:00", want: []string{bare}, stoppedAt: at, hasStop: true}, {before: "complete", at: "08:20:00", stoppedAt: "gone"}}},
		{"breaker delete fails", remindCase{level: "critical", failStopDelete: true}, []string{"SCHEDULE_MISSED"},
			[]pass{{at: "08:10:00", want: []string{bare}, stoppedAt: at, hasStop: true},
				{before: "complete", at: "08:20:00", err: "delete reminder stop", stoppedAt: at, hasStop: true}}},
		{"rejected config", remindCase{level: "critical", rejected: true}, []string{"SCHEDULE_MISSED"},
			[]pass{{at: "08:10:00", want: []string{bare}, stoppedAt: at, hasStop: true}}},
		{"publish fails", remindCase{level: "critical", failPublish: true}, []string{"SCHEDULE_MISSED"},
			[]pass{{at: "08:10:00", err: "stop reminders", hasStop: true}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			run, s := tt.c.start(t)
			stopKey := map[string]ddbtypes.AttributeValue{"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("p")},
				"SK": &ddbtypes.AttributeValueMemberS{Value: types.StopRemindersSK("2026-11-30", tt.stop[0])}}
			item := sItem(tt.stop[1:]...)
			maps.Copy(item, stopKey)
			_, err := s.Client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &s.ControlTable, Item: item})
			must(t, err)
			for _, step := range tt.passes {
				switch step.before {
				case "unstop":
					_, err := s.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: &s.ControlTable, Key: stopKey})
					must(t, err)
				case "complete":
					must(t, s.SetTriggerStatus(ctx, "p", "cron", "2026-11-30", types.TriggerStatusCompleted))
				}
				got, err := run(step.at)
				if (err != nil) != (step.err != "") || err != nil && !strings.Contains(err.Error(), step.err) {
					t.Errorf("%s: err = %v, want one containing %q", step.at, err, step.err)
				}
				var sent []string
				for _, e := range got {
					sent = append(sent, fmt.Sprintf("%s | %s | %v", e.Summary, e.Message, e.Detail))
				}
				problems, err := s.ListOpenProblems(ctx)
				must(t, err)
				stoppedAt := "gone"
				if len(problems) == 1 {
					stoppedAt = problems[0].StoppedAt
				}
				out, err := s.Client.GetItem(ctx, &dynamodb.GetItemInput{TableName: &s.ControlTable, Key: stopKey})
				must(t, err)
				if !slices.Equal(sent, step.want) || stoppedAt != step.stoppedAt || (out.Item != nil) != step.hasStop {
					t.Errorf("%s: published %q, stoppedAt %q, breaker %v; want %q, %q and breaker %v",
						step.at, sent, stoppedAt, out.Item != nil, step.want, step.stoppedAt, step.hasStop)
				}
			}
		})
	}
}

// TestOpenFor: whole minutes, and hours with no zero minute part.
func TestOpenFor(t *testing.T) {
	for d, want := range map[time.Duration]string{10 * time.Minute: "10m", 45*time.Minute + 59*time.Second: "45m", 2 * time.Hour: "2h", 90 * time.Minute: "1h30m", 61 * time.Minute: "1h1m", 30 * time.Second: "0m"} {
		if got := openFor(d); got != want {
			t.Errorf("openFor(%v) = %q, want %q", d, got, want)
		}
	}
}
