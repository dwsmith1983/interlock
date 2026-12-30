package lambda

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"

	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	ebTypes "github.com/aws/aws-sdk-go-v2/service/eventbridge/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// repeatingTypes are the events that stay open as a problem row until their
// problem clears, for the level's reminders.
var repeatingTypes = map[string]bool{
	string(types.EventManualRerunRequired):     true,
	string(types.EventScheduleMissed):          true,
	string(types.EventIrregularScheduleMissed): true,
	string(types.EventSensorDeadlineExpired):   true,
	string(types.EventRetryExhausted):          true,
	string(types.EventValidationExhausted):     true,
	string(types.EventSLABreach):               true,
	string(types.EventRelativeSLABreach):       true,
	string(types.EventRunOverdue):              true,
	string(types.EventSFNTimeout):              true,
	string(types.EventInfraFailure):            true,
	string(types.EventJobOutcomeUnknown):       true,
}

// IsRepeatingType reports whether eventType opens a problem row.
func IsRepeatingType(eventType string) bool { return repeatingTypes[eventType] }

// PublishEvent sends an event to EventBridge. It is safe to call when
// EventBridge is nil or EventBusName is empty (returns nil with no action).
// With d.Mapping set the event carries the pipeline's criticality, and a
// repeating event for a pipeline and date whose level reminds first opens its
// problem row (openProblem) and is marked Problem, so the event-sink opens the
// row as well.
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
	if len(detail) > 0 && detail[0] != nil {
		evt.Detail = detail[0]
	}
	if d.Mapping != nil {
		m := cachedMapping(ctx, d, pipelineID)
		evt.Criticality = m.Criticality(pipelineID)
		if repeatingTypes[eventType] && pipelineID != "" && date != "" && m.Reminds(evt.Criticality) {
			evt.Problem = true
			openProblem(ctx, d, eventType, evt)
		}
	}
	evt.Summary, evt.ProblemKey = eventSummary(evt.Criticality, eventType, pipelineID, date, evt.Detail)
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
	return partialFailure(eventType, out)
}

// partialFailure is the error for a PutEvents call whose entry was refused,
// naming the first entry's error code and message, or nil.
func partialFailure(eventType string, out *eventbridge.PutEventsOutput) error {
	if out.FailedEntryCount == 0 {
		return nil
	}
	code, msg := "", ""
	if len(out.Entries) > 0 && out.Entries[0].ErrorCode != nil {
		code = *out.Entries[0].ErrorCode
		if out.Entries[0].ErrorMessage != nil {
			msg = *out.Entries[0].ErrorMessage
		}
	}
	return fmt.Errorf("publish %s event: partial failure (code=%s, message=%s)", eventType, code, msg)
}

// cachedMapping is the cached mapping row. A row that cannot be read or
// decoded gives nil, which Criticality reads as critical and Reminds as
// reminding, so the event still pages and its problem stays open.
func cachedMapping(ctx context.Context, d *Deps, pipelineID string) *types.Mapping {
	m, err := d.Mapping.Get(ctx)
	if err != nil {
		d.Logger.WarnContext(ctx, "mapping unavailable, event marked critical", "pipeline", pipelineID, "error", err)
		return nil
	}
	return m
}

// openProblem writes the event's problem row. A failed write is logged and the
// event is still published, since a lost first alert costs more than a lost
// reminder; the event-sink opens the row again on delivery.
func openProblem(ctx context.Context, d *Deps, eventType string, evt types.InterlockEvent) {
	if err := d.Store.OpenProblem(ctx, ProblemOf(eventType, evt)); err != nil {
		d.Logger.WarnContext(ctx, "failed to open problem row, publishing anyway",
			"pipeline", evt.PipelineID, "date", evt.Date, "type", eventType, "error", err)
	}
}

// ProblemOf is the problem row an event of eventType opens, copying a manual
// rerun's completedAt.
func ProblemOf(eventType string, evt types.InterlockEvent) store.Problem {
	p := store.Problem{PipelineID: evt.PipelineID, Schedule: evt.ScheduleID, Date: evt.Date, Type: eventType}
	if eventType == string(types.EventManualRerunRequired) {
		p.CompletedAt, _ = evt.Detail["completedAt"].(string)
	}
	return p
}

// eventSummary is the one-line text an SNS target sends, and the key that
// names one problem: pipeline, date and type. An event with no pipeline is
// named interlock and, like one with no date, has no key. An ALERT_REMINDER
// names its problem's type and key, with a note such as "(open 40m, reminder
// 4, rerun in progress)", and a REMINDERS_STOPPED likewise with "(reminders
// stopped by jsmith)".
func eventSummary(level, eventType, pipelineID, date string, detail map[string]interface{}) (summary, key string) {
	name := pipelineID
	if name == "" {
		name = "interlock"
		date = ""
	}
	note := ""
	switch eventType {
	case string(types.EventAlertReminder):
		eventType, _ = detail["problemType"].(string)
		note = fmt.Sprintf("(open %v, reminder %v", detail["openFor"], detail["reminder"])
		if rerun, _ := detail["rerunInProgress"].(bool); rerun {
			note += ", rerun in progress"
		}
		note += ")"
	case string(types.EventRemindersStopped):
		eventType, _ = detail["problemType"].(string)
		note = "(reminders stopped"
		if by, _ := detail["by"].(string); by != "" {
			note += " by " + by
		}
		note += ")"
	}
	parts := []string{strings.ToUpper(level), name, eventType, date, note}
	if date != "" {
		key = pipelineID + "#" + date + "#" + eventType
		parts = append(parts, "key="+key)
	}
	return strings.Join(slices.DeleteFunc(parts, func(s string) bool { return s == "" }), " "), key
}
