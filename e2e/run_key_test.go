//go:build e2e

package e2e

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestScenarioBadRunKey: the 06:00 pass writes the RUN# rows of pipelines A
// and B. A then gets a row written by hand whose key is the date plus "x",
// inside the dates the watchdog reads. B is healthy. Both miss their 08:00
// start-by. The 08:05 pass succeeds: B gets its SCHEDULE_MISSED, A gets one
// WATCHDOG_DEGRADED naming the bad key (read by run reconciliation and the
// start-by check), an open problem and no SCHEDULE_MISSED. The 08:06 pass
// sends A no second WATCHDOG_DEGRADED. With the bad row deleted, the 08:10
// pass clears the problem and A gets its SCHEDULE_MISSED.
func TestScenarioBadRunKey(t *testing.T) {
	const bad, good = "bad-run-key", "bad-run-key-healthy"
	start, date := startDay(t)
	badKey := date + "x"
	degraded := string(types.EventWatchdogDegraded)
	for _, id := range []string{bad, good} {
		cfg := scenarioConfig(id)
		cfg.Schedule.Cron = "0 8 * * *"
		putConfig(t, cfg)
	}
	invokeWatchdog(t)
	putRunDate(t, bad, badKey)
	t.Cleanup(func() { deleteControlRow(t, types.PipelinePK(bad), types.RunSK(badKey)) })
	missed := string(types.EventScheduleMissed)
	passAt := func(minute int) time.Time {
		return time.Date(start.Year(), start.Month(), start.Day(), 8, minute, 0, 0, time.UTC)
	}

	advanceTo(t, passAt(5))
	invokeWatchdog(t)
	waitEvents(t, good, date, map[string]int{missed: 1})
	sum := sha256.Sum256([]byte(badKey))
	badRowDate := "run-" + hex.EncodeToString(sum[:8]) // the bad row's problem and event date
	waitEvents(t, bad, badRowDate, map[string]int{degraded: 1})
	e := ofDate(events(t, bad), badRowDate, eventDate)[0]
	if e.Detail["kind"] != "bad-run-row" || e.Detail["runKey"] != strconv.Quote(badKey) {
		t.Fatalf("event = %+v, want the bad row's kind and quoted key", e)
	}
	if problemRow(t, bad, badRowDate, degraded) == nil {
		t.Fatal("no open problem for the bad row")
	}
	waitFor(t, deliverTimeout, "the bad row alert on Slack", func() bool { return len(slackCalls(t, bad)) > 0 })
	if calls := slackCalls(t, bad); len(calls) != 1 || !strings.Contains(calls[0].Text, "*WATCHDOG_DEGRADED*") ||
		!strings.Contains(calls[0].Text, strconv.Quote(badKey)) {
		t.Fatalf("Slack posts for %s = %+v, want one WATCHDOG_DEGRADED naming %s", bad, calls, strconv.Quote(badKey))
	}

	advanceTo(t, passAt(6))
	invokeWatchdog(t)
	deleteControlRow(t, types.PipelinePK(bad), types.RunSK(badKey))
	advanceTo(t, passAt(10))
	invokeWatchdog(t)
	waitEvents(t, bad, date, map[string]int{missed: 1})
	waitEvents(t, bad, badRowDate, map[string]int{degraded: 1})
	if problemRow(t, bad, badRowDate, degraded) != nil {
		t.Error("problem for the deleted row still open")
	}
}
