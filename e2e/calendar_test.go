//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// The mapping row's company-shutdown calendar covers the day and its
// quarter-close calendar does not. Three pipelines expect a run by 08:00
// (cron and a RUN# row). The follower names company-shutdown: its 06:00
// sensor is suppressed with one PIPELINE_EXCLUDED, nothing launches, and the
// 08:05 watchdog pass publishes no SCHEDULE_MISSED for it. The other names
// quarter-close: its job fails once and the orchestrator's failure retry,
// which reads the config cache, runs it again. The sentinel names no calendar
// and never turns ready, so the same watchdog pass reports it missed.
func TestScenarioSharedCalendar(t *testing.T) {
	const followerID, otherID, sentinelID = "calendar-follower", "calendar-other", "calendar-sentinel"
	start, date := startDay(t)
	putMapping(t, types.Mapping{Calendars: map[string][]types.DateRange{
		"company-shutdown": {{From: date, To: date}},
		"quarter-close":    {{From: start.AddDate(0, 0, 30).Format(smokeDateLayout), To: start.AddDate(0, 0, 31).Format(smokeDateLayout)}},
	}})
	calendars := map[string]string{followerID: "company-shutdown", otherID: "quarter-close", sentinelID: ""}
	for id, calendar := range calendars {
		cfg := scenarioConfig(id)
		cfg.Schedule.Cron = "0 8 * * *"
		cfg.Job.MaxRetries = 1
		if calendar != "" {
			cfg.Schedule.Exclude = &types.ExclusionConfig{Calendars: []string{calendar}}
		}
		putConfig(t, cfg)
		putRunDate(t, id, date)
	}
	t.Cleanup(func() { // configs naming a calendar first, so no load sees them without the row
		ctx, cancel := callCtx()
		defer cancel()
		keys := [][2]string{{types.PipelinePK(followerID), types.ConfigSK}, {types.PipelinePK(otherID), types.ConfigSK}, {types.MappingPK, types.MappingSK}}
		for _, k := range keys {
			key := map[string]ddbtypes.AttributeValue{"PK": &ddbtypes.AttributeValueMemberS{Value: k[0]}, "SK": &ddbtypes.AttributeValueMemberS{Value: k[1]}}
			if _, err := ddb.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: aws.String(controlTable), Key: key}); err != nil {
				t.Errorf("delete %s %s: %v", k[0], k[1], err)
			}
		}
	})

	writeReady(t, followerID, date)
	writeReady(t, otherID, date)
	excluded := string(types.EventPipelineExcluded)
	waitEvents(t, followerID, date, map[string]int{excluded: 1})
	runA := waitLaunch(t, otherID, 1)
	reportJobOn(t, "cron", otherID, date, runA, types.JobEventFail)
	runB := waitLaunch(t, otherID, 2)
	reportJobOn(t, "cron", otherID, date, runB, types.JobEventSuccess)
	waitFor(t, settleTimeout, otherID+" retry to succeed", func() bool {
		return executionStatus(t, runB) == sfntypes.ExecutionStatusSucceeded
	})

	advanceTo(t, time.Date(start.Year(), start.Month(), start.Day(), 8, 5, 0, 0, time.UTC))
	invokeWatchdog(t)
	missed := string(types.EventScheduleMissed)
	waitEvents(t, sentinelID, date, map[string]int{missed: 1})
	waitAlerts(t, sentinelID, alert{sentinelID, date, missed})
	waitAlerts(t, followerID, alert{followerID, date, excluded})
	waitEvents(t, followerID, date, map[string]int{excluded: 1})
	jf, jc := string(types.EventJobFailed), string(types.EventJobCompleted)
	waitAlerts(t, otherID, alert{otherID, date, jf}, alert{otherID, date, jc})
	assertLaunches(t, followerID, 0)
	assertLaunches(t, otherID, 2)
	assertLaunches(t, sentinelID, 0)
}
