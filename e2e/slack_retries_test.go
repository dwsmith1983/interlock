//go:build e2e

package e2e

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

const (
	// retryAfterSeconds is the Retry-After the mock answers with, well above
	// the 2 s deploy.py deploy --e2e caps the dispatcher's own wait at
	// (E2E_ALERT_RETRY_MAX_SECONDS), so a retry that ignores it comes too soon.
	retryAfterSeconds = 10
	// alertMaxReceives is the alert queue's maxReceiveCount.
	alertMaxReceives = 10
)

// slackReply is a scripted refusal (e2e/mock/slack.go).
type slackReply struct {
	Status     int    `json:"status,omitempty"`
	Error      string `json:"error,omitempty"`
	RetryAfter int    `json:"retryAfter,omitempty"`
}

// scriptSlack makes the mock refuse the pipeline's next posts with replies.
func scriptSlack(t *testing.T, pipeline string, replies ...slackReply) {
	t.Helper()
	mockDo(t, http.MethodPost, "/slack/script", map[string]any{"match": "| " + pipeline + " |", "replies": replies},
		http.StatusNoContent)
}

// threadRows returns the sort keys of the dispatcher's Slack thread rows for
// the pipeline.
func threadRows(t *testing.T, pipeline string) []string {
	t.Helper()
	ctx, cancel := callCtx()
	defer cancel()
	out, err := ddb.Query(ctx, &dynamodb.QueryInput{
		TableName:              aws.String(eventsTable),
		ConsistentRead:         aws.Bool(true),
		KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :thread)"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
			":pk":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipeline)},
			":thread": &ddbtypes.AttributeValueMemberS{Value: "THREAD"},
		},
	})
	if err != nil {
		t.Fatalf("query thread rows for %s: %v", pipeline, err)
	}
	var sks []string
	for _, item := range out.Items {
		if sk, ok := item["SK"].(*ddbtypes.AttributeValueMemberS); ok {
			sks = append(sks, sk.Value)
		}
	}
	return sks
}

// TestScenarioSlackRateLimited: Slack refuses the first post with
// ratelimited and a Retry-After. The dispatcher hides the message for at
// least that long, then posts it once.
func TestScenarioSlackRateLimited(t *testing.T) {
	const pipeline = "e2e-slack-ratelimited"
	start, date := startDay(t)
	scriptSlack(t, pipeline, slackReply{Status: http.StatusTooManyRequests, Error: "ratelimited", RetryAfter: retryAfterSeconds})

	ev := types.InterlockEvent{PipelineID: pipeline, ScheduleID: streamSchedule, Date: date, Message: "job failed", Timestamp: start}
	posted := postAlert(t, types.EventJobFailed, ev, 2)
	assertPost(t, posted, types.EventJobFailed, ev, "", false)

	refused := slackCalls(t, pipeline)[0]
	if refused.Status != http.StatusTooManyRequests || refused.Error != "ratelimited" || refused.TS != "" || refused.Text != posted.Text {
		t.Errorf("first post = %+v, want the same alert refused with 429 ratelimited", refused)
	}
	// Both times are the mock's clock. The second post may come later than
	// Retry-After (the queue poll), never sooner; a second allows for the
	// rounding of visibility timeouts.
	gap := posted.At.Sub(refused.At)
	t.Logf("retry came %s after the refusal (Retry-After %d s)", gap, retryAfterSeconds)
	if gap < (retryAfterSeconds-1)*time.Second {
		t.Errorf("retry came %s after the refusal, want at least Retry-After (%d s)", gap, retryAfterSeconds)
	}
	if rows, want := threadRows(t, pipeline), "THREAD#"+streamSchedule+"#"+date; !slices.Equal(rows, []string{want}) {
		t.Errorf("thread rows = %v, want only %s", rows, want)
	}
}

// TestScenarioSlackDLQ: Slack refuses every post (500 and invalid_auth in
// turn). The alert queue moves the message to the alert DLQ after
// alertMaxReceives receives: the mock saw that many tries and no post went
// through, so no thread row was saved.
func TestScenarioSlackDLQ(t *testing.T) {
	const pipeline = "e2e-slack-dlq"
	start, date := startDay(t)
	var replies []slackReply
	for i := range alertMaxReceives + 2 { // more than the tries, so none is accepted
		replies = append(replies, []slackReply{{Status: http.StatusInternalServerError}, {Error: "invalid_auth"}}[i%2])
	}
	scriptSlack(t, pipeline, replies...)

	ev := types.InterlockEvent{PipelineID: pipeline, ScheduleID: streamSchedule, Date: date, Message: "job failed", Timestamp: start}
	putAlertEvent(t, types.EventJobFailed, ev)

	// Every other scenario's alerts are posted, so only this pipeline's
	// should reach the DLQ. The drain deletes every message, so any other
	// fails here.
	var dead, others []alert
	waitFor(t, 4*deliverTimeout, "the alert on the alert DLQ", func() bool {
		drainQueue(t, alertDLQ, func(body string) {
			if a := parseAlert(t, body); a.Pipeline == pipeline {
				dead = append(dead, a)
			} else {
				others = append(others, a)
			}
		})
		return len(dead) > 0
	})
	if len(others) > 0 {
		t.Errorf("alert DLQ holds other pipelines' alerts: %+v", others)
	}
	if want := (alert{Pipeline: pipeline, Date: date, Type: string(types.EventJobFailed)}); len(dead) != 1 || dead[0] != want {
		t.Errorf("alert DLQ messages = %+v, want only %+v", dead, want)
	}

	calls := slackCalls(t, pipeline)
	if len(calls) != alertMaxReceives {
		t.Errorf("Slack tries = %d, want %d: %+v", len(calls), alertMaxReceives, calls)
	}
	for i, c := range calls {
		if c.TS != "" || (c.Status == http.StatusOK && c.Error == "") {
			t.Errorf("try %d = %+v, want refused", i+1, c)
		}
	}
	if rows := threadRows(t, pipeline); len(rows) != 0 {
		t.Errorf("thread rows written for a refused alert: %v", rows)
	}
}
