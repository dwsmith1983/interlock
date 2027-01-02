package watchdog

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// sendReminders deletes each open problem row whose problem has cleared
// (problemCleared) and reminds about the rest when due (remindIfDue). A pass
// with rows reloads the configs and the mapping, so one current load backs
// every decision. A rejected config keeps its pipeline's rows, which still
// remind; a mapping that does not decode reads as nil, so every level reminds
// on every pass. A failed problem read, config or mapping load, delete or
// publish is returned.
func sendReminders(ctx context.Context, d *lambda.Deps) error {
	problems, err := d.Store.ListOpenProblems(ctx)
	if err != nil {
		return err
	}
	if len(problems) == 0 {
		return nil
	}
	d.ConfigCache.Invalidate()
	configs, err := d.ConfigCache.GetAll(ctx)
	if err != nil {
		return fmt.Errorf("load configs: %w", err)
	}
	rejected, err := d.ConfigCache.Rejected(ctx)
	if err != nil {
		return fmt.Errorf("load rejected configs: %w", err)
	}
	var m *types.Mapping
	if d.Mapping != nil {
		m, err = d.Mapping.Get(ctx)
		if errors.Is(err, store.ErrMappingUnreadable) {
			d.Logger.WarnContext(ctx, "mapping does not decode, every problem reminds on every pass", "error", err)
		} else if err != nil {
			return fmt.Errorf("load mapping: %w", err)
		}
	}

	var errs []error
	for _, p := range problems {
		isRejected := slices.ContainsFunc(rejected, func(r store.RejectedConfig) bool { return r.PipelineID == p.PipelineID })
		if err := clearOrRemind(ctx, d, configs[p.PipelineID], m, p, isRejected); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// clearOrRemind deletes p's breaker row, if any, then p's row when its problem
// has cleared or rolled over (rolledOver), publishing nothing, else applies the
// breaker or reminds when due (stopOrRemind); a rejected config is not a
// removed pipeline, so it never clears. A failed check is logged and sends
// nothing; a failed delete or publish is returned, and a failed breaker delete
// keeps p's row for the next pass.
func clearOrRemind(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, m *types.Mapping, p store.Problem, isRejected bool) error {
	if isRejected {
		return stopOrRemind(ctx, d, m, p, nil)
	}
	cleared, tr, err := problemCleared(ctx, d, cfg, m, p)
	if err != nil {
		d.Logger.WarnContext(ctx, "problem check failed, keeping the row",
			"pipelineId", p.PipelineID, "date", p.Date, "type", p.Type, "error", err)
		return nil
	}
	reason := []any{"reason", "resolved"}
	if !cleared {
		key, at, rolled := rolledOver(ctx, d, cfg, p)
		if !rolled {
			return stopOrRemind(ctx, d, m, p, tr)
		}
		reason = []any{"reason", "next start-by passed", "nextRunKey", key, "startBy", at.UTC().Format(time.RFC3339)}
	}
	// A breaker left behind would stop a later problem with the same key.
	if p.Stop != nil {
		if err := d.Store.DeleteReminderStop(ctx, p.PipelineID, p.Date, p.Type); err != nil {
			return err
		}
	}
	deleted, err := d.Store.DeleteProblem(ctx, p)
	if err != nil || !deleted {
		return err
	}
	d.Logger.InfoContext(ctx, "problem cleared", append([]any{"pipelineId", p.PipelineID, "date", p.Date, "type", p.Type}, reason...)...)
	return nil
}

// stopOrRemind applies p's breaker row: a new one stops its reminders
// (stopReminders), one already applied sends nothing. Without one, a row
// stopped before has its breaker deleted, so its stoppedAt is cleared and the
// reminders resume at once if due (remindIfDue).
func stopOrRemind(ctx context.Context, d *lambda.Deps, m *types.Mapping, p store.Problem, tr *types.ControlRecord) error {
	switch {
	case p.Stop != nil && p.StoppedAt == "":
		return stopReminders(ctx, d, p)
	case p.Stop != nil:
		return nil
	case p.StoppedAt != "":
		if err := d.Store.SetProblemStopped(ctx, p, ""); err != nil {
			d.Logger.WarnContext(ctx, "failed to clear stoppedAt, the next pass tries again",
				"pipelineId", p.PipelineID, "date", p.Date, "type", p.Type, "error", err)
		} else {
			d.Logger.InfoContext(ctx, "breaker row deleted, reminders resumed", "pipelineId", p.PipelineID, "date", p.Date, "type", p.Type)
		}
	}
	return remindIfDue(ctx, d, m, p, tr)
}

// stopReminders publishes REMINDERS_STOPPED for p, with the breaker's by and
// why when set, then sets the row's stoppedAt. A failed publish is returned and
// leaves the row for the next pass; a failed set is logged.
func stopReminders(ctx context.Context, d *lambda.Deps, p store.Problem) error {
	detail := map[string]interface{}{"problemType": p.Type, "firstSeen": p.FirstSeen}
	msg := p.Type + " reminders stopped"
	if p.Stop.By != "" {
		detail["by"] = p.Stop.By
		msg += " by " + p.Stop.By
	}
	if p.Stop.Why != "" {
		detail["why"] = p.Stop.Why
		msg += ": " + p.Stop.Why
	}
	if err := lambda.PublishEvent(ctx, d, string(types.EventRemindersStopped), p.PipelineID, p.Schedule, p.Date, msg, detail); err != nil {
		return fmt.Errorf("stop reminders %q/%s/%s: %w", p.PipelineID, p.Date, p.Type, err)
	}
	if err := d.Store.SetProblemStopped(ctx, p, d.Now().UTC().Format(time.RFC3339)); err != nil {
		d.Logger.WarnContext(ctx, "failed to set stoppedAt, the next pass may publish again",
			"pipelineId", p.PipelineID, "date", p.Date, "type", p.Type, "error", err)
	}
	return nil
}

// problemCleared reports whether p no longer needs reminders: always without a
// config, for a dry run (lambda.IsDryRun), a type that does not repeat, a
// calendar-excluded date or a level whose reminder is none; otherwise by type,
// from the date's trigger row. A missed schedule clears once the run started
// (runStarted), an SLA breach once a run of the date succeeded
// (dateSucceeded), an overdue run once the run finished, a manual rerun once
// the row is not the COMPLETED one it was raised for, and the rest once a run
// COMPLETED. A bad RUN# row clears once it reads or is gone (RunRowBad). It
// returns the trigger row it read, if any. A failed read is returned.
func problemCleared(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, m *types.Mapping, p store.Problem) (bool, *types.ControlRecord, error) {
	if cfg != nil && p.RunKey != "" {
		bad, err := d.Store.RunRowBad(ctx, p.PipelineID, p.RunKey)
		return !bad, nil, err
	}
	if cfg == nil || !lambda.IsRepeatingType(p.Type) || lambda.IsExcludedDate(cfg, p.Date) ||
		!m.Reminds(m.Criticality(p.PipelineID)) {
		return true, nil, nil
	}
	if dryRun, err := lambda.IsDryRun(ctx, d, cfg, p.PipelineID, p.Date); err != nil || dryRun {
		return dryRun, nil, err
	}
	if p.Type == string(types.EventIrregularScheduleMissed) {
		cleared, err := inclusionDateCleared(ctx, d, cfg, p)
		return cleared, nil, err
	}
	tr, err := d.Store.GetTrigger(ctx, p.PipelineID, p.Schedule, p.Date)
	if err != nil {
		return false, nil, err
	}
	switch types.EventDetailType(p.Type) {
	case types.EventScheduleMissed:
		return tr != nil && runStarted(*tr), tr, nil
	case types.EventSLABreach, types.EventRelativeSLABreach:
		return dateSucceeded(tr), tr, nil
	case types.EventRunOverdue:
		finished, _ := lambda.RunFinished(ctx, d, tr, p.PipelineID, p.Schedule, p.Date)
		return finished, tr, nil
	case types.EventManualRerunRequired:
		return tr == nil || tr.Status != types.TriggerStatusCompleted || tr.CompletedAt != p.CompletedAt, tr, nil
	default: // clearsOnCompletion
		return tr != nil && tr.Status == types.TriggerStatusCompleted, tr, nil
	}
}

// clearsOnCompletion are the types a COMPLETED run clears, so a RUNNING
// trigger row for one is a rerun in progress.
var clearsOnCompletion = map[string]bool{string(types.EventSensorDeadlineExpired): true, string(types.EventRetryExhausted): true,
	string(types.EventValidationExhausted): true, string(types.EventSFNTimeout): true, string(types.EventInfraFailure): true,
	string(types.EventJobOutcomeUnknown): true}

// reminderGrace: watchdog passes land a little early or late, and without it a
// 10m reminder on a 5m schedule slips to 15m every other time.
const reminderGrace = time.Minute

// remindIfDue publishes p's ALERT_REMINDER once its level's interval, less
// reminderGrace, passed since lastSent, then marks the row sent. A level with
// no interval reminds on every pass, with a warning, so a gap stays loud; none
// sends nothing. A failed publish is returned and leaves the row for the next
// pass; a failed mark is logged.
func remindIfDue(ctx context.Context, d *lambda.Deps, m *types.Mapping, p store.Problem, tr *types.ControlRecord) error {
	level := m.Criticality(p.PipelineID)
	if !m.Reminds(level) {
		return nil
	}
	interval := m.ReminderInterval(level)
	if interval == 0 {
		d.Logger.WarnContext(ctx, "no reminder interval for the level, reminding on every pass",
			"level", level, "pipelineId", p.PipelineID, "date", p.Date, "type", p.Type)
	}
	now := d.Now()
	if lastSent, err := time.Parse(time.RFC3339, p.LastSent); err == nil && interval > 0 && now.Sub(lastSent) < interval-reminderGrace {
		return nil
	}
	firstSeen, _ := time.Parse(time.RFC3339, p.FirstSeen)
	detail := map[string]interface{}{"problemType": p.Type, "firstSeen": p.FirstSeen,
		"openFor": openFor(now.Sub(firstSeen)), "reminder": p.Count}
	msg := fmt.Sprintf("%s open %s, reminder %d", p.Type, detail["openFor"], p.Count)
	if p.RunKey != "" {
		detail["runKey"] = store.QuoteValue(p.RunKey)
		msg += ", RUN# row " + store.QuoteValue(p.RunKey)
	}
	if tr != nil && tr.Status == types.TriggerStatusRunning && clearsOnCompletion[p.Type] {
		detail["rerunInProgress"] = true
		msg += ", rerun in progress"
	}
	if err := lambda.PublishEvent(ctx, d, string(types.EventAlertReminder), p.PipelineID, p.Schedule, p.Date, msg, detail); err != nil {
		return fmt.Errorf("remind %q/%s/%s: %w", p.PipelineID, p.Date, p.Type, err)
	}
	if _, err := d.Store.MarkReminderSent(ctx, p, now); err != nil {
		d.Logger.WarnContext(ctx, "failed to mark the reminder sent, the next pass may repeat it",
			"pipelineId", p.PipelineID, "date", p.Date, "type", p.Type, "error", err)
	}
	return nil
}

// openFor is d in whole minutes: "10m", "2h" or "1h30m".
func openFor(d time.Duration) string {
	s := strings.TrimSuffix(d.Truncate(time.Minute).String(), "0s")
	if strings.HasSuffix(s, "h0m") {
		s = strings.TrimSuffix(s, "0m")
	}
	return cmp.Or(s, "0m")
}

// inclusionDateCleared: the date left the config's inclusion dates, or one
// of its trigger rows, daily or hourly, shows the run started.
func inclusionDateCleared(ctx context.Context, d *lambda.Deps, cfg *types.PipelineConfig, p store.Problem) (bool, error) {
	if cfg.Schedule.Include == nil || !slices.Contains(cfg.Schedule.Include.Dates, p.Date) {
		return true, nil
	}
	rows, err := d.Store.ListTriggers(ctx, p.PipelineID, p.Schedule, p.Date, p.Date)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(rows, runStarted), nil
}

// dateSucceeded reports whether a run of the trigger row's date succeeded:
// one completed first (firstCompletedAt), so a rerun that is running or
// failed since keeps it, or the row is COMPLETED, as one completed by hand is.
func dateSucceeded(tr *types.ControlRecord) bool {
	return tr != nil && (tr.FirstCompletedAt != "" || tr.Status == types.TriggerStatusCompleted)
}

// runStarted reports whether a trigger row shows its run started: the job
// started (startedAt set) or the row is no longer RUNNING.
func runStarted(tr types.ControlRecord) bool {
	return tr.StartedAt != "" || tr.Status != types.TriggerStatusRunning
}
