package lambda

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebTypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// PublishEvent sends an event to EventBridge. It is safe to call when
// EventBridge is nil or EventBusName is empty (returns nil with no action).
// With d.Mapping set the event carries the pipeline's criticality.
func PublishEvent(ctx context.Context, d *Deps, eventType, pipelineID, schedule, date, message string, detail ...map[string]interface{}) error {
	if d.EventBridge == nil || d.EventBusName == "" {
		return nil
	}

	evt := types.InterlockEvent{
		PipelineID: pipelineID,
		ScheduleID: schedule,
		Date:       date,
		Message:    message,
		Timestamp:  d.Now(),
	}
	if d.Mapping != nil {
		evt.Criticality = criticality(ctx, d, pipelineID)
	}
	evt.Summary, evt.ProblemKey = eventSummary(evt.Criticality, eventType, pipelineID, date)
	if len(detail) > 0 && detail[0] != nil {
		evt.Detail = detail[0]
	}
	detailJSON, err := json.Marshal(evt)
	if err != nil {
		return fmt.Errorf("marshal event detail: %w", err)
	}

	source := types.EventSource
	detailStr := string(detailJSON)

	out, err := d.EventBridge.PutEvents(ctx, &eventbridge.PutEventsInput{
		Entries: []ebTypes.PutEventsRequestEntry{
			{
				Source:       &source,
				DetailType:   &eventType,
				Detail:       &detailStr,
				EventBusName: &d.EventBusName,
			},
		},
	})
	if err != nil {
		return fmt.Errorf("publish %s event: %w", eventType, err)
	}
	if out.FailedEntryCount > 0 {
		code, msg := "", ""
		if len(out.Entries) > 0 && out.Entries[0].ErrorCode != nil {
			code = *out.Entries[0].ErrorCode
			if out.Entries[0].ErrorMessage != nil {
				msg = *out.Entries[0].ErrorMessage
			}
		}
		return fmt.Errorf("publish %s event: partial failure (code=%s, message=%s)", eventType, code, msg)
	}
	return nil
}

// criticality is the pipeline's level from the cached mapping row. A row that
// cannot be read or decoded gives critical, so the event still pages.
func criticality(ctx context.Context, d *Deps, pipelineID string) string {
	m, err := d.Mapping.Get(ctx)
	if err != nil {
		d.Logger.WarnContext(ctx, "mapping unavailable, event marked critical", "pipeline", pipelineID, "error", err)
		return types.LevelCritical
	}
	return m.Criticality(pipelineID)
}

// eventSummary is the one-line text an SNS target sends, and the key that
// names one problem: pipeline, date and type. An event with no pipeline is
// named interlock and, like one with no date, has no key.
func eventSummary(level, eventType, pipelineID, date string) (summary, key string) {
	name := pipelineID
	if name == "" {
		name = "interlock"
		date = ""
	}
	parts := make([]string, 0, 5)
	if level != "" {
		parts = append(parts, strings.ToUpper(level))
	}
	parts = append(parts, name, eventType)
	if date != "" {
		key = pipelineID + "#" + date + "#" + eventType
		parts = append(parts, date, "key="+key)
	}
	return strings.Join(parts, " "), key
}
