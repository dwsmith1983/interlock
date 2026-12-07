//go:build e2e

package e2e

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"

	dispatcher "github.com/dwsmith1983/interlock/internal/lambda/alert"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// As deploy.py deploy --e2e sets them for the alert-dispatcher.
const (
	slackChannel = "C0E2EALERTS"
	slackToken   = "xoxb-e2e-dummy" // a dummy: an e2e build posts only to the mock
)

// slackCall is one chat.postMessage the mock received (e2e/mock/slack.go).
type slackCall struct {
	Channel        string    `json:"channel"`
	Text           string    `json:"text"`
	ThreadTS       string    `json:"threadTs"`
	ReplyBroadcast bool      `json:"replyBroadcast"`
	Token          string    `json:"token"`
	Status         int       `json:"status"`
	Error          string    `json:"error"` // Slack's ok:false error, or ""
	TS             string    `json:"ts"`    // "" when refused
	At             time.Time `json:"at"`    // the mock's real time
}

// slackCalls returns the posts whose text names pipeline, oldest first.
func slackCalls(t *testing.T, pipeline string) []slackCall {
	t.Helper()
	var all, mine []slackCall
	if err := json.Unmarshal(mockDo(t, http.MethodGet, "/slack/calls", nil, http.StatusOK), &all); err != nil {
		t.Fatalf("decode the mock's Slack calls: %v", err)
	}
	for _, c := range all {
		if strings.Contains(c.Text, "| "+pipeline+" |") {
			mine = append(mine, c)
		}
	}
	return mine
}

// postAlert puts the event on the bus, waits for the mock's nth post for its
// pipeline, reads once more to fail on a late duplicate, and returns it.
func postAlert(t *testing.T, detailType types.EventDetailType, ev types.InterlockEvent, n int) slackCall {
	t.Helper()
	putAlertEvent(t, detailType, ev)
	var calls []slackCall
	waitFor(t, deliverTimeout, string(detailType)+" on Slack", func() bool {
		calls = slackCalls(t, ev.PipelineID)
		return len(calls) >= n
	})
	if calls = slackCalls(t, ev.PipelineID); len(calls) != n {
		t.Fatalf("Slack posts for %s = %+v, want %d", ev.PipelineID, calls, n)
	}
	return calls[n-1]
}

// putAlertEvent puts the event on the bus as a Lambda would.
func putAlertEvent(t *testing.T, detailType types.EventDetailType, ev types.InterlockEvent) {
	t.Helper()
	detail, err := json.Marshal(ev)
	if err != nil {
		t.Fatalf("marshal %s: %v", detailType, err)
	}
	ctx, cancel := callCtx()
	out, err := busAPI.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{{
		EventBusName: aws.String(eventBus), Source: aws.String(types.EventSource),
		DetailType: aws.String(string(detailType)), Detail: aws.String(string(detail)),
	}}})
	cancel()
	if err != nil {
		t.Fatalf("put %s: %v", detailType, err)
	}
	if e := out.Entries[0]; out.FailedEntryCount != 0 {
		t.Fatalf("put %s: rejected: %s: %s", detailType, aws.ToString(e.ErrorCode), aws.ToString(e.ErrorMessage))
	}
}

// assertPost checks that got is the post of the event: its text, in the
// channel, with the token, accepted, and in thread (none for "").
func assertPost(t *testing.T, got slackCall, detailType types.EventDetailType, ev types.InterlockEvent, thread string, broadcast bool) {
	t.Helper()
	want := slackCall{Channel: slackChannel, Text: dispatcher.FormatAlertText(string(detailType), ev), ThreadTS: thread,
		ReplyBroadcast: broadcast, Token: slackToken, Status: http.StatusOK, TS: got.TS, At: got.At}
	if got != want || got.TS == "" {
		t.Errorf("Slack post of %s = %+v, want %+v", detailType, got, want)
	}
}

// TestScenarioSlackThreads: alerts with a run date share a thread per pipeline
// and date; dateless ones share one per pipeline and real UTC day (the SQS
// SentTimestamp), so a reply there is required only if the day did not change.
func TestScenarioSlackThreads(t *testing.T) {
	const pipeline = "e2e-slack-threads"
	start, date := startDay(t)

	met := types.InterlockEvent{PipelineID: pipeline, ScheduleID: streamSchedule, Date: date, Message: "SLA met", Timestamp: start}
	first := postAlert(t, types.EventSLAMet, met, 1)
	assertPost(t, first, types.EventSLAMet, met, "", false)

	failed := met
	failed.Message = "job failed"
	assertPost(t, postAlert(t, types.EventJobFailed, failed, 2), types.EventJobFailed, failed, first.TS, false)

	day := time.Now().UTC().Format(time.DateOnly)
	invalid := types.InterlockEvent{PipelineID: pipeline, Message: "config rejected", Timestamp: start}
	own := postAlert(t, types.EventConfigInvalid, invalid, 3)
	assertPost(t, own, types.EventConfigInvalid, invalid, "", false)

	again := invalid
	again.Message = "config rejected again"
	second := postAlert(t, types.EventConfigInvalid, again, 4)
	thread, broadcast := own.TS, true
	if time.Now().UTC().Format(time.DateOnly) != day && second.ThreadTS == "" {
		// The real UTC day changed between the two, so this one started the
		// new day's thread.
		thread, broadcast = "", false
	}
	assertPost(t, second, types.EventConfigInvalid, again, thread, broadcast)

	// Threads key on schedule and date: another run date starts its own.
	next := met
	next.Date = start.AddDate(0, 0, 1).Format(smokeDateLayout)
	assertPost(t, postAlert(t, types.EventSLAMet, next, 5), types.EventSLAMet, next, "", false)
}
