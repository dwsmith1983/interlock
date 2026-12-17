package deploy_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

type obj = map[string]interface{}

// pollRun is what one walk of the job poll loop saw: the Wait of each poll,
// the JOB_RUNNING_LONG attempts, and the state and event the walk ended on.
type pollRun struct {
	waits  []int
	alerts int
	end    string
	event  interface{}
}

// walkJobPollLoop runs the rendered ASL from InitJobPollLoop against doc for at
// most maxPolls polls. CheckJob reports event from poll finishAt on (never when
// 0) and before that a failed status call, which carries no event, as a running
// job does. alertFails makes JobRunningLong fail into its Catch. Only the state
// features the poll loop uses are interpreted; anything else fails the test.
func walkJobPollLoop(t *testing.T, doc obj, maxPolls, finishAt int, event string, alertFails bool) pollRun {
	t.Helper()
	states := loadASL(t).States
	var run pollRun
	name := "InitJobPollLoop"
	for ; len(run.waits) <= maxPolls; run.end = name {
		var st obj
		require.NoError(t, json.Unmarshal(states[name], &st), "state %q", name)
		next, _ := st["Next"].(string)
		resultPath, _ := st["ResultPath"].(string)
		switch {
		case name == "CompleteTrigger" || name == "RecordInfraFailure":
			run.end, run.event = name, lookup(t, doc, "$.checkJobResult.event")
			return run
		case name == "CheckJob":
			res := obj{"mode": "check-job", "error": "status check failed"}
			if finishAt > 0 && len(run.waits) >= finishAt {
				res = obj{"mode": "check-job", "event": event}
			}
			doc[strings.TrimPrefix(resultPath, "$.")] = res
		case name == "JobRunningLong":
			run.alerts++
			if alertFails {
				c := st["Catch"].([]interface{})[0].(obj)
				resultPath, next = c["ResultPath"].(string), c["Next"].(string)
			}
			doc[strings.TrimPrefix(resultPath, "$.")] = obj{}
		case st["Type"] == "Wait":
			run.waits = append(run.waits, int(lookup(t, doc, st["SecondsPath"].(string)).(float64)))
		case st["Type"] == "Pass":
			val := st["Result"]
			if params, ok := st["Parameters"].(obj); ok {
				val = resolveParams(t, doc, params)
			}
			doc[strings.TrimPrefix(resultPath, "$.")] = val
		case st["Type"] == "Choice":
			next = st["Default"].(string)
			for _, c := range st["Choices"].([]interface{}) {
				if rule := c.(obj); choiceMatches(t, doc, rule) {
					next = rule["Next"].(string)
					break
				}
			}
		default:
			t.Fatalf("walk reached unsupported state %q", name)
		}
		name = next
	}
	return run
}

func choiceMatches(t *testing.T, doc, rule obj) bool {
	t.Helper()
	if not, ok := rule["Not"].(obj); ok {
		return !choiceMatches(t, doc, not)
	}
	path := rule["Variable"].(string)
	if want, ok := rule["IsPresent"].(bool); ok {
		return resolvePath(doc, path) == want
	}
	v := lookup(t, doc, path)
	switch {
	case rule["StringEquals"] != nil:
		return v == rule["StringEquals"]
	case rule["NumericGreaterThanEquals"] != nil:
		return v.(float64) >= rule["NumericGreaterThanEquals"].(float64)
	case rule["NumericGreaterThanEqualsPath"] != nil:
		return v.(float64) >= lookup(t, doc, rule["NumericGreaterThanEqualsPath"].(string)).(float64)
	}
	t.Fatalf("unsupported choice rule %v", rule)
	return false
}

// resolveParams resolves a Parameters block: static values, paths and
// States.MathAdd of two paths.
func resolveParams(t *testing.T, doc, params obj) obj {
	t.Helper()
	out := obj{}
	for k, v := range params {
		key, isPath := strings.CutSuffix(k, ".$")
		switch expr, _ := v.(string); {
		case !isPath:
			out[k] = v
		case strings.HasPrefix(expr, "States.MathAdd("):
			sum := 0.0
			for _, p := range pathRefRE.FindAllString(expr, -1) {
				sum += lookup(t, doc, p).(float64)
			}
			out[key] = sum
		default:
			out[key] = lookup(t, doc, expr)
		}
	}
	return out
}

func lookup(t *testing.T, doc obj, path string) interface{} {
	t.Helper()
	var cur interface{} = doc
	for _, seg := range strings.Split(strings.TrimPrefix(path, "$."), ".") {
		m, ok := cur.(obj)
		require.Truef(t, ok, "path %q not found", path)
		cur, ok = m[seg]
		require.Truef(t, ok, "path %q not found", path)
	}
	return cur
}

// pollDoc is the state document entering InitJobPollLoop.
func pollDoc(interval, window int) obj {
	return obj{"config": obj{"jobCheckIntervalSeconds": float64(interval), "jobPollWindowSeconds": float64(window)}}
}

func repeat(v, n int) []int {
	out := make([]int, n)
	for i := range out {
		out[i] = v
	}
	return out
}

// TestASL_JobPollLoopPastWindow: a job still running when its poll window
// passes is alerted on once and polled on, the interval doubling to 900 s (an
// interval already at or above 900 keeps its value), until its own result
// goes to CompleteTrigger. A status call that keeps failing never ends the
// loop, and a failed alert is not sent again.
func TestASL_JobPollLoopPastWindow(t *testing.T) {
	tests := []struct {
		name       string
		doc        obj
		maxPolls   int
		finishAt   int
		event      string
		alertFails bool
		wantWaits  []int
		wantAlerts int
		wantEnd    string
	}{
		{name: "failing status calls double up to the cap", doc: pollDoc(60, 300), maxPolls: 11,
			wantWaits: []int{60, 60, 60, 60, 60, 120, 240, 480, 900, 900, 900, 900}, wantAlerts: 1, wantEnd: "CheckJob"},
		{name: "exactly the cap keeps it", doc: pollDoc(900, 1800), maxPolls: 5,
			wantWaits: repeat(900, 6), wantAlerts: 1, wantEnd: "CheckJob"},
		{name: "above the cap keeps it", doc: pollDoc(1200, 1200), maxPolls: 5,
			wantWaits: repeat(1200, 6), wantAlerts: 1, wantEnd: "CheckJob"},
		{name: "failed alert is not repeated", doc: pollDoc(60, 120), maxPolls: 6, alertFails: true,
			wantWaits: []int{60, 60, 120, 240, 480, 900, 900}, wantAlerts: 1, wantEnd: "CheckJob"},
		{name: "success after the window completes the run", doc: pollDoc(60, 120), maxPolls: 20, finishAt: 4, event: "success",
			wantWaits: []int{60, 60, 120, 240}, wantAlerts: 1, wantEnd: "CompleteTrigger"},
		{name: "failure after the window goes to CompleteTrigger", doc: pollDoc(60, 120), maxPolls: 20, finishAt: 3, event: "fail",
			wantWaits: []int{60, 60, 120}, wantAlerts: 1, wantEnd: "CompleteTrigger"},
		{name: "success inside the window sends no alert", doc: pollDoc(60, 300), maxPolls: 20, finishAt: 2, event: "success",
			wantWaits: []int{60, 60}, wantEnd: "CompleteTrigger"},
		{name: "window not a multiple of the interval alerts after the second poll", doc: pollDoc(60, 90), maxPolls: 4,
			wantWaits: []int{60, 60, 120, 240, 480}, wantAlerts: 1, wantEnd: "CheckJob"},
		{name: "job's own timeout after the window goes to CompleteTrigger", doc: pollDoc(60, 120), maxPolls: 20, finishAt: 3, event: "timeout",
			wantWaits: []int{60, 60, 120}, wantAlerts: 1, wantEnd: "CompleteTrigger"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			run := walkJobPollLoop(t, tt.doc, tt.maxPolls, tt.finishAt, tt.event, tt.alertFails)
			require.Equal(t, tt.wantWaits, run.waits, "waits")
			require.Equal(t, tt.wantAlerts, run.alerts, "JOB_RUNNING_LONG attempts")
			require.Equal(t, tt.wantEnd, run.end, "end state")
			if tt.event != "" {
				require.Equal(t, tt.event, run.event, "event CompleteTrigger reads")
			}
		})
	}
}

// TestASL_OnlyJobResultReachesCompleteTrigger: CompleteTrigger is entered only
// from IsJobDone, and only CheckJob writes $.checkJobResult, so the event it
// reads is always the job's own result, never one the poll loop made up.
func TestASL_OnlyJobResultReachesCompleteTrigger(t *testing.T) {
	for name, raw := range loadASL(t).States {
		var st struct {
			Next, Default, ResultPath string
			Choices, Catch            []struct{ Next, ResultPath string }
		}
		require.NoError(t, json.Unmarshal(raw, &st), "state %q", name)
		targets := []string{st.Next, st.Default}
		writers := []string{st.ResultPath}
		for _, c := range append(st.Choices, st.Catch...) {
			targets, writers = append(targets, c.Next), append(writers, c.ResultPath)
		}
		for _, to := range targets {
			if to == "CompleteTrigger" && name != "IsJobDone" {
				t.Errorf("state %q goes to CompleteTrigger; only IsJobDone may", name)
			}
		}
		for i, path := range writers {
			if path == "$.checkJobResult" && (name != "CheckJob" || i > 0) {
				t.Errorf("state %q writes $.checkJobResult; only CheckJob's result may", name)
			}
		}
	}
}
