//go:build e2e

package e2e

import (
	"encoding/json"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebtypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// sinkFailure is one record the event-sink's failure destination sent to its
// DLQ: why Lambda gave up, after how many tries, and the event.
type sinkFailure struct {
	Condition  string
	Invokes    int
	DetailType string
	Pipeline   string
}

func parseSinkFailure(t *testing.T, body string) sinkFailure {
	t.Helper()
	var rec struct {
		RequestContext struct {
			Condition              string `json:"condition"`
			ApproximateInvokeCount int    `json:"approximateInvokeCount"`
		} `json:"requestContext"`
		RequestPayload struct {
			DetailType string `json:"detail-type"`
			Detail     struct {
				PipelineID string `json:"pipelineId"`
			} `json:"detail"`
		} `json:"requestPayload"`
	}
	if err := json.Unmarshal([]byte(body), &rec); err != nil {
		t.Fatalf("sink DLQ message is not a failure record (%v): %s", err, body)
	}
	return sinkFailure{rec.RequestContext.Condition, rec.RequestContext.ApproximateInvokeCount,
		rec.RequestPayload.DetailType, rec.RequestPayload.Detail.PipelineID}
}

// TestScenarioEventSinkFailure puts an event on the bus that the event-sink
// cannot decode (its timestamp is not a time). EventBridge invokes the sink
// asynchronously, Lambda tries it three times (its default two retries), and
// the failure destination sends it to the sink DLQ, as Terraform wires it.
// Nothing is written to the events table for it.
func TestScenarioEventSinkFailure(t *testing.T) {
	const pipeline = "e2e-sink-reject"
	ctx, cancel := callCtx()
	out, err := busAPI.PutEvents(ctx, &eventbridge.PutEventsInput{Entries: []ebtypes.PutEventsRequestEntry{{
		EventBusName: aws.String(eventBus),
		Source:       aws.String(types.EventSource),
		DetailType:   aws.String(string(types.EventJobTriggered)), // on no alert or SNS rule
		Detail:       aws.String(`{"pipelineId":"` + pipeline + `","timestamp":"not a time"}`),
	}}})
	cancel()
	if err != nil {
		t.Fatalf("put the event: %v", err)
	}
	if out.FailedEntryCount != 0 {
		e := out.Entries[0]
		t.Fatalf("put the event: rejected: %s: %s", aws.ToString(e.ErrorCode), aws.ToString(e.ErrorMessage))
	}

	// Every record is kept: no other event should have failed in the sink so
	// far, so a record from another pipeline fails the test.
	var all, mine []sinkFailure
	waitFor(t, 2*deliverTimeout, "the event on the sink DLQ", func() bool {
		drainQueue(t, sinkDLQ, func(body string) {
			f := parseSinkFailure(t, body)
			if all = append(all, f); f.Pipeline == pipeline {
				mine = append(mine, f)
			}
		})
		return len(mine) > 0
	})
	for _, f := range all {
		if f.Pipeline != pipeline {
			t.Errorf("sink DLQ holds another pipeline's event: %+v", f)
		}
	}
	// A duplicate would have to arrive within the drain's quiet window, two
	// empty 1 s long polls, about 2 s.
	want := sinkFailure{Condition: "RetriesExhausted", Invokes: 3, DetailType: string(types.EventJobTriggered), Pipeline: pipeline}
	if len(mine) != 1 || mine[0] != want {
		t.Fatalf("sink DLQ records = %+v, want only %+v", mine, want)
	}
	if evs := events(t, pipeline); len(evs) != 0 {
		t.Fatalf("events written for the rejected event: %+v", evs)
	}
}
