package watchdog

import (
	"context"
	"strings"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// rolloverAt returns the first run after date, in run key order, whose
// start-by falls after `after` and at or before now: its key and start-by,
// or an empty key when none has. The date's own run never counts, nor does a
// run whose start-by came at or before `after`. A daily date counts only the
// first run of each later day, so a daily date on a cron that became hourly
// rolls at the start-by of a later day's first run. Runs come from the
// current schedule with exclusions applied, walked from two days before
// `after`, so a key whose period ended before `after` still counts when its
// start-by falls after it, and from no earlier than runKeysDaysBack days
// before now, the dates the watchdog reads. An include date with no
// schedule.time starts by its local midnight. The error is the schedule's.
func rolloverAt(cfg *types.PipelineConfig, date string, after, now time.Time) (runKey string, startBy time.Time, err error) {
	from := after.AddDate(0, 0, -2)
	if floor := now.AddDate(0, 0, -runKeysDaysBack); from.Before(floor) {
		from = floor
	}
	// A day past now lists a key whose period starts at now.
	runs, err := lambda.ExpectedRuns(cfg, from, now.AddDate(0, 0, 1))
	if err != nil {
		return "", time.Time{}, err
	}
	prevDay := ""
	for _, r := range runs {
		key := r.RunKey
		if !strings.Contains(date, "T") && len(key) >= len(date) {
			// A daily date rolls like a daily run: at the first run of a later day.
			day := key[:len(date)]
			if day == prevDay {
				continue
			}
			prevDay, key = day, day
		}
		if key <= date {
			continue
		}
		at := r.StartBy
		if at.IsZero() {
			if at, err = lambda.IncludeStartBy(r.RunKey, "00:00", lambda.ResolveTimezone(cfg.Schedule.Timezone)); err != nil {
				return "", time.Time{}, err
			}
		}
		if at.After(after) && !at.After(now) {
			return r.RunKey, at, nil
		}
	}
	return "", time.Time{}, nil
}

// rolledOver reports whether date problem p rolled over: a later run reached
// its start-by after p was first seen (rolloverAt). A RUN# row problem never
// does. A firstSeen that does not parse or a schedule error logs a WARN and
// reads as no rollover, so the row keeps reminding.
func rolledOver(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, p store.Problem) (runKey string, startBy time.Time, ok bool) {
	if p.RunKey != "" {
		return "", time.Time{}, false
	}
	firstSeen, err := time.Parse(time.RFC3339, p.FirstSeen)
	if err == nil {
		runKey, startBy, err = rolloverAt(cfg, p.Date, firstSeen, d.Now())
	}
	if err != nil {
		d.Logger.WarnContext(ctx, "rollover check failed, the problem keeps reminding",
			"pipelineId", p.PipelineID, "date", p.Date, "type", p.Type, "error", err)
		return "", time.Time{}, false
	}
	return runKey, startBy, runKey != ""
}
