package sla

import (
	"context"
	"errors"
	"fmt"
	"time"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// handleSLACancel deletes unfired SLA schedules and records the run's SLA
// verdict. SLA_MET is the verdict for a run that completed before the breach
// time: the status the state machine passes for its own run, or the trigger
// row's when it passes none. A rerun accepted before this step has already set
// the row RUNNING. SLA_BREACH is the verdict once the breach time has passed,
// for a run in any status. Only SLA_MET is published: the watchdog sends
// SLA_BREACH at the breach time. Without a relative SLA, a run whose RUN# row
// the schedule wrote is judged against the row's SLA times, and gets no verdict
// when the row has none. Any other run is judged against the input's deadline,
// and a date that deadline does not fit gets no verdict. A date gets one
// verdict: the first is recorded on its trigger row, and a rerun of the date
// gets none. A trigger row read that fails is returned, before anything is
// published, as is a failed SLA_BREACH write. An input with
// no SLA (the config has no sla now) is judged by the row alone, and returns
// with no verdict when the row is not one the schedule wrote with SLA times:
// with nothing deleted, or with both schedules deleted when the row does not
// read.
func handleSLACancel(ctx context.Context, d *lambda.Deps, input lambda.SLAMonitorInput) (lambda.SLAMonitorOutput, error) {
	// The watchdog makes schedules only from a row's SLA times here, so the
	// row is read first and a run without them costs no Scheduler calls.
	if !inputHasSLA(input) {
		warningAt, breachAt, fromRow, err := rowSLATimes(ctx, d, input)
		if err != nil {
			return lambda.SLAMonitorOutput{}, err
		}
		if !fromRow || breachAt == "" {
			return lambda.SLAMonitorOutput{}, nil
		}
		input.WarningAt, input.BreachAt = warningAt, breachAt
	}

	// Schedule names need only the execution date, so delete them first: a
	// row or config read error below must not leave them to fire.
	if err := lambda.DeleteSLASchedules(ctx, d, input.PipelineID, input.ScheduleID, input.Date); err != nil {
		d.Logger.WarnContext(ctx, "delete schedule failed", "pipeline", input.PipelineID, "date", input.Date, "error", err)
	}

	// Each branch adds what the verdict is judged against: a relative verdict
	// must not name the deadline.
	detail := map[string]interface{}{"source": "cancel"}
	if input.WarningAt == "" && input.BreachAt == "" {
		if input.MaxDuration != "" && input.SensorArrivalAt != "" {
			calc, err := lambda.HandleSLACalculate(input, d.Now())
			if err != nil {
				return lambda.SLAMonitorOutput{}, fmt.Errorf("cancel recalculate (relative): %w", err)
			}
			input.WarningAt = calc.WarningAt
			input.BreachAt = calc.BreachAt
			detail["maxDuration"] = input.MaxDuration
			detail["sensorArrivalAt"] = input.SensorArrivalAt
		} else if warningAt, breachAt, fromRow, err := rowSLATimes(ctx, d, input); err != nil {
			return lambda.SLAMonitorOutput{}, err
		} else if fromRow {
			input.WarningAt, input.BreachAt = warningAt, breachAt
			addDeadline(detail, input)
		} else if input.Deadline != "" && lambda.SLADeadlineFitsDate(input.Deadline, input.Date) {
			calcInput := input
			if d.Store != nil {
				cfg, cfgErr := d.Store.GetConfig(ctx, input.PipelineID)
				if cfgErr != nil {
					return lambda.SLAMonitorOutput{}, fmt.Errorf("cancel config lookup for %s: %w", input.PipelineID, cfgErr)
				}
				if cfg == nil {
					d.Logger.WarnContext(ctx, "config not found in cancel, using the execution date as the SLA date",
						"pipeline", input.PipelineID)
				}
				calcInput.Date = lambda.ResolveSLADate(cfg, input.Date)
			}
			calc, err := lambda.HandleSLACalculate(calcInput, d.Now())
			if err != nil {
				return lambda.SLAMonitorOutput{}, fmt.Errorf("cancel recalculate: %w", err)
			}
			input.WarningAt = calc.WarningAt
			input.BreachAt = calc.BreachAt
			addDeadline(detail, input)
		}
	} else {
		// The caller or, for an input with no SLA, the RUN# row gave the times.
		addDeadline(detail, input)
	}
	if input.BreachAt != "" {
		detail["breachAt"] = input.BreachAt
	}

	now := d.Now().UTC()
	alertType := string(types.EventSLAMet)
	if input.BreachAt != "" {
		breachAt, _ := time.Parse(time.RFC3339, input.BreachAt)
		if !breachAt.IsZero() && (now.After(breachAt) || now.Equal(breachAt)) {
			alertType = string(types.EventSLABreach)
		}
	}

	record := true
	if input.WarningAt == "" && input.BreachAt == "" {
		d.Logger.WarnContext(ctx, "no SLA deadline could be determined, skipping verdict",
			"pipeline", input.PipelineID, "date", input.Date)
		record = false
	}
	var tr *types.ControlRecord
	if record && d.Store != nil {
		var err error
		tr, err = d.Store.GetTrigger(ctx, input.PipelineID, input.ScheduleID, input.Date)
		if err != nil {
			// Nothing is published yet, so a retry of the step repeats nothing.
			return lambda.SLAMonitorOutput{}, fmt.Errorf("cancel trigger lookup: %w", err)
		}
		runStatus := input.Status
		if runStatus == "" && tr != nil {
			runStatus = tr.Status
		}
		if runStatus != "" {
			detail["status"] = runStatus
		}
		switch {
		case tr == nil:
			d.Logger.InfoContext(ctx, "skipping SLA verdict, pipeline was never triggered",
				"pipeline", input.PipelineID, "date", input.Date, "alertType", alertType)
			record = false
		case tr.SLAVerdict != "":
			// A date is judged by the first run that yields a verdict.
			d.Logger.InfoContext(ctx, "skipping SLA verdict, the date already has one",
				"pipeline", input.PipelineID, "date", input.Date, "slaVerdict", tr.SLAVerdict)
			record = false
		case alertType == string(types.EventSLAMet) && runStatus != types.TriggerStatusCompleted:
			// A run that failed or never finished has not met its SLA.
			d.Logger.InfoContext(ctx, "skipping SLA_MET, the run did not complete",
				"pipeline", input.PipelineID, "date", input.Date, "status", runStatus)
			record = false
		}
	}

	d.Logger.InfoContext(ctx, "cancelled SLA schedules",
		"pipeline", input.PipelineID, "alertType", alertType)
	if record {
		if alertType == string(types.EventSLAMet) {
			if err := lambda.PublishEvent(ctx, d, alertType, input.PipelineID, input.ScheduleID, input.Date,
				fmt.Sprintf("pipeline %s: %s", input.PipelineID, alertType), detail); err != nil {
				return lambda.SLAMonitorOutput{}, fmt.Errorf("publish SLA cancel verdict: %w", err)
			}
		}
		if tr != nil {
			err := d.Store.RecordSLAVerdict(ctx, input.PipelineID, input.ScheduleID, input.Date, alertType)
			switch {
			case err != nil && alertType == string(types.EventSLAMet):
				// Not returned: a retry of the step would publish SLA_MET again,
				// while a lost record costs a repeat only if a rerun follows.
				d.Logger.ErrorContext(ctx, "recording the SLA_MET verdict failed, a rerun may publish another",
					"pipeline", input.PipelineID, "date", input.Date, "error", err)
			case err != nil:
				return lambda.SLAMonitorOutput{}, fmt.Errorf("record SLA_BREACH verdict: %w", err)
			}
		}
	}

	return lambda.SLAMonitorOutput{
		AlertType: alertType,
		WarningAt: input.WarningAt,
		BreachAt:  input.BreachAt,
		FiredAt:   now.Format(time.RFC3339),
	}, nil
}

// inputHasSLA reports whether the cancel input carries an SLA: a deadline, a
// relative SLA or the times themselves. The state machine sends none when the
// config has no sla.
func inputHasSLA(input lambda.SLAMonitorInput) bool {
	return input.Deadline != "" || input.MaxDuration != "" || input.WarningAt != "" || input.BreachAt != ""
}

// rowSLATimes returns the SLA warning and breach on the run's RUN# row
// (lambda.RunSLATimes) in RFC3339, "" for none, with fromRow true when the
// schedule wrote the row. A row with a warning and no breach has no SLA times.
// No row, a row written by hand or a row that does not read gives fromRow
// false, so the run is judged from the input. For an input with no SLA, a row
// that does not read gets both schedules deleted, as entries made while it
// still read may be waiting, and a run with no SLA times on its row logs only
// at DEBUG. A failed read is returned.
func rowSLATimes(ctx context.Context, d *lambda.Deps, input lambda.SLAMonitorInput) (warningAt, breachAt string, fromRow bool, err error) {
	if d.Store == nil {
		return "", "", false, nil
	}
	run, err := d.Store.GetRun(ctx, input.PipelineID, input.Date)
	var bad *store.BadRunRowError
	switch {
	case errors.As(err, &bad) && !inputHasSLA(input):
		if delErr := lambda.DeleteSLASchedules(ctx, d, input.PipelineID, input.ScheduleID, input.Date); delErr != nil {
			d.Logger.WarnContext(ctx, "delete schedule failed", "pipeline", input.PipelineID, "date", input.Date, "error", delErr)
		}
		d.Logger.WarnContext(ctx, "run row does not read in cancel and the input has no SLA, no SLA verdict",
			"pipeline", input.PipelineID, "date", input.Date, "error", err)
		return "", "", false, nil
	case errors.As(err, &bad):
		d.Logger.WarnContext(ctx, "run row does not read in cancel, judging the SLA from the input",
			"pipeline", input.PipelineID, "date", input.Date, "error", err)
		return "", "", false, nil
	case err != nil:
		return "", "", false, fmt.Errorf("cancel run lookup for %s: %w", input.PipelineID, err)
	case run == nil || run.ScheduledFrom == "":
		if !inputHasSLA(input) {
			logNothingToCancel(ctx, d, input)
			return "", "", false, nil
		}
		d.Logger.InfoContext(ctx, "the run has no RUN# row the schedule wrote, judging the SLA from the input",
			"pipeline", input.PipelineID, "date", input.Date, "handRow", run != nil)
		return "", "", false, nil
	}
	warning, breach, _, err := lambda.RunSLATimes(nil, run, input.Date, d.Now())
	if err != nil {
		return "", "", false, fmt.Errorf("cancel run SLA times for %s: %w", input.PipelineID, err)
	}
	// A warning with no breach to warn of is a row written wrong.
	if breach.IsZero() && !warning.IsZero() {
		d.Logger.WarnContext(ctx, "RUN# row has an SLA warning and no breach, no SLA verdict",
			"pipeline", input.PipelineID, "date", input.Date, "warningAt", warning.Format(time.RFC3339))
		return "", "", true, nil
	}
	if breach.IsZero() && !inputHasSLA(input) {
		logNothingToCancel(ctx, d, input)
	}
	// A deadline of the other cadence has no SLA either, so only one that fits
	// the date is a mismatch.
	if breach.IsZero() && input.Deadline != "" && lambda.SLADeadlineFitsDate(input.Deadline, input.Date) {
		d.Logger.WarnContext(ctx, "run row has no SLA times, ignoring the input's deadline",
			"pipeline", input.PipelineID, "date", input.Date, "deadline", input.Deadline)
	}
	return rfc3339(warning), rfc3339(breach), true, nil
}

// logNothingToCancel logs, at DEBUG, a run with no SLA in the cancel input or
// on its RUN# row: it needs no Scheduler call and gets no verdict.
func logNothingToCancel(ctx context.Context, d *lambda.Deps, input lambda.SLAMonitorInput) {
	d.Logger.DebugContext(ctx, "no SLA in the input or on the run's RUN# row, nothing to cancel",
		"pipeline", input.PipelineID, "date", input.Date)
}

// rfc3339 formats t in RFC3339, or "" when it is zero.
func rfc3339(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(time.RFC3339)
}
