package stream

import (
	"context"
	"testing"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestStreamJobFail_NoRestart: CompleteTrigger owns retries, so a fail or
// timeout row starts nothing and writes nothing.
func TestStreamJobFail_NoRestart(t *testing.T) {
	runJobFailCases(t, []jobFailCase{
		{name: "fail", event: types.JobEventFail, maxRetries: 2},
		{name: "timeout", event: types.JobEventTimeout, maxRetries: 2},
	})
}

// TestStreamJobFail_DryRunStartedRun: a failed job of a run that started before
// the switch to dry run is reported as a live one, even when the date has a
// dry-run marker too. A date closed at its cutoff never started, so its marker
// decides.
func TestStreamJobFail_DryRunStartedRun(t *testing.T) {
	for _, tt := range []struct {
		name, status, startedAt string
		marker                  bool
		want                    types.EventDetailType
	}{
		{name: "running", status: types.TriggerStatusRunning, want: types.EventJobFailed},
		{name: "closed before its job row arrived, with a marker", status: types.TriggerStatusFailedFinal,
			startedAt: "2026-03-07T08:00:00Z", marker: true, want: types.EventJobFailed},
		{name: "closed at its cutoff, with a marker", status: types.TriggerStatusFailedFinal, marker: true, want: types.EventDryRunRetryExhausted},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, mem, _, eb := jobWorld(t, dryRunConfig())
			row := completedRow(testDate, "")
			row["status"] = &ddbtypes.AttributeValueMemberS{Value: tt.status}
			if tt.startedAt != "" {
				row["startedAt"] = &ddbtypes.AttributeValueMemberS{Value: tt.startedAt}
			}
			mem.Put("control", row)
			if tt.marker {
				seedDryRunMarker(mem, testDate, "2026-03-07T07:00:00Z")
			}

			if err := handleRecord(context.Background(), d, jobRecord("INSERT", testDate, types.JobEventFail, "")); err != nil {
				t.Fatalf("handleRecord: %v", err)
			}

			if len(eb.events) != 1 || eb.events[0].Type != string(tt.want) {
				t.Errorf("events = %+v, want one %s", eb.events, tt.want)
			}
		})
	}
}
