//go:build e2e

package e2e

import (
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestScenarioStartByInDSTGap: a daily cron time inside New York's
// spring-forward gap (02:30) still gives the date a start-by time, at the
// gap's end (03:00 EDT). A pass at 01:00 EST writes the date's RUN# row, one
// at 01:59 EST publishes nothing, and the pass just after 03:00 EDT publishes
// one SCHEDULE_MISSED with that start-by.
// Instead of startDay, the scenario moves the shared simulated clock forward
// to the next New York spring-forward day after the mock's now, so every
// later scenario starts after that day.
func TestScenarioStartByInDSTGap(t *testing.T) {
	const id = "start-by-dst-gap"
	newYork, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatalf("load zone: %v", err)
	}
	day := nextSpringForward(t, mockNow(t), newYork)
	date := day.Format(smokeDateLayout)
	gapEnd := time.Date(day.Year(), day.Month(), day.Day(), 3, 0, 0, 0, newYork)

	cfg := scenarioConfig(id)
	cfg.Schedule.Cron, cfg.Schedule.Timezone = "30 2 * * *", "America/New_York"
	putConfig(t, cfg)

	advanceTo(t, gapEnd.Add(-time.Hour))
	invokeWatchdog(t)
	advanceTo(t, gapEnd.Add(-time.Minute))
	invokeWatchdog(t)
	advanceTo(t, gapEnd.Add(30*time.Second))
	invokeWatchdog(t)

	missed := string(types.EventScheduleMissed)
	waitEvents(t, id, date, map[string]int{missed: 1})
	evs := ofDate(events(t, id), date, eventDate)
	if got, want := evs[0].Detail["startBy"], gapEnd.UTC().Format(time.RFC3339); got != want {
		t.Fatalf("%s detail.startBy = %v, want %s (detail: %v)", missed, got, want, evs[0].Detail)
	}
	waitAlerts(t, id, date, alert{id, date, missed})
}

// nextSpringForward returns the first date after now's date on which 02:30
// does not exist in loc.
func nextSpringForward(t *testing.T, now time.Time, loc *time.Location) time.Time {
	t.Helper()
	y, m, d := now.In(loc).Date()
	for i := 1; i <= 400; i++ {
		if at := time.Date(y, m, d+i, 2, 30, 0, 0, loc); at.Hour() != 2 {
			return time.Date(y, m, d+i, 0, 0, 0, 0, time.UTC)
		}
	}
	t.Fatalf("no spring-forward day in %s within 400 days of %s", loc, now.Format(time.RFC3339))
	return time.Time{}
}
