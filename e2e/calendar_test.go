//go:build e2e

package e2e

import (
	"testing"
	"time"

	sfntypes "github.com/aws/aws-sdk-go-v2/service/sfn/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// The mapping row's company-shutdown calendar covers the day and its
// quarter-close calendar does not. Three pipelines have an 08:00 cron, and
// the 06:00 watchdog pass writes RUN# rows for the two that expect a run. The
// follower names company-shutdown, so it has no row: its 06:00 sensor is
// suppressed with one PIPELINE_EXCLUDED, nothing launches, and the 08:05
// watchdog pass publishes no SCHEDULE_MISSED for it. The other names
// quarter-close: its job fails once and the orchestrator's failure retry,
// which reads the config cache, runs it again. The sentinel names no calendar
// and never turns ready, so the same watchdog pass reports it missed. The
// row maps the sentinel to high, so its SCHEDULE_MISSED from the watchdog is
// high and reaches the high SNS topic. It maps the other to non-critical,
// which has no topic, so its JOB_FAILED reaches Slack only. Every event of
// the unmapped follower is critical; its PIPELINE_EXCLUDED is not an SNS type.
func TestScenarioSharedCalendar(t *testing.T) {
	const followerID, otherID, sentinelID = "calendar-follower", "calendar-other", "calendar-sentinel"
	start, date := startDay(t)
	putMapping(t, types.Mapping{Calendars: map[string][]types.DateRange{
		"company-shutdown": {{From: date, To: date}},
		"quarter-close":    {{From: start.AddDate(0, 0, 30).Format(smokeDateLayout), To: start.AddDate(0, 0, 31).Format(smokeDateLayout)}},
	}, Pipelines: map[string]types.PipelineLevel{
		sentinelID: {Criticality: types.LevelHigh},
		otherID:    {Criticality: types.LevelNonCritical},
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
	}
	invokeWatchdog(t)
	t.Cleanup(func() { // configs naming a calendar first, so no load sees them without it
		deleteControlRow(t, types.PipelinePK(followerID), types.ConfigSK)
		deleteControlRow(t, types.PipelinePK(otherID), types.ConfigSK)
		putMapping(t, types.Mapping{})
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
	waitAlerts(t, sentinelID, date, alert{sentinelID, date, missed})
	waitAlerts(t, followerID, date, alert{followerID, date, excluded})
	waitEvents(t, followerID, date, map[string]int{excluded: 1})
	jf, jc := string(types.EventJobFailed), string(types.EventJobCompleted)
	waitAlerts(t, otherID, date, alert{otherID, date, jf}, alert{otherID, date, jc})
	// Keep this order: the checks for nothing rely on the sentinel's summary
	// arriving first, since every event they could catch was published before it.
	waitSNS(t, types.LevelHigh, sentinelID, date, snsSummary(types.LevelHigh, sentinelID, missed, date))
	for _, level := range []string{types.LevelCritical, types.LevelHigh} {
		waitSNS(t, level, otherID, date)
		waitSNS(t, level, followerID, date)
	}
	waitSNS(t, types.LevelCritical, sentinelID, date)
	assertLaunches(t, followerID, 0)
	assertLaunches(t, otherID, 2)
	assertLaunches(t, sentinelID, 0)
	assertCriticality(t, sentinelID, date, types.LevelHigh)
	assertCriticality(t, followerID, date, types.LevelCritical)
	assertCriticality(t, otherID, date, types.LevelNonCritical)
}
