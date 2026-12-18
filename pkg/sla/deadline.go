// Package sla provides pure time calculation functions for SLA deadline computation.
package sla

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// CalculateAbsoluteDeadline computes breach and warning times from a deadline string.
//
// Deadline formats:
//   - "HH:MM" — absolute time of day (daily pipelines)
//   - ":MM"   — minutes past the processing hour (hourly pipelines)
//
// Date formats:
//   - "2006-01-02"    — daily
//   - "2006-01-02T15" — hourly (hour encoded in date)
//
// The warning time is breachAt minus expectedDuration.
func CalculateAbsoluteDeadline(date, deadline, expectedDuration, timezone string, now time.Time) (breach, warning time.Time, err error) {
	dur, err := time.ParseDuration(expectedDuration)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("parse expectedDuration %q: %w", expectedDuration, err)
	}

	loc := time.UTC
	if timezone != "" {
		loc, err = time.LoadLocation(timezone)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("load timezone %q: %w", timezone, err)
		}
	}

	now = now.In(loc)

	// y, mo, d and hour place the deadline: the execution date (and its
	// hour) when the caller supplied a parseable one, else now. With an
	// explicit date the deadline must NOT roll forward: rolling forward makes
	// a run that finished after its deadline look like it met the SLA, makes
	// the reconcile breach branch unreachable, and schedules breach alerts a
	// day late. LocalInstant places each wall time, so a deadline in a
	// spring-forward gap falls at the gap's end and a repeated one at its
	// first occurrence.
	y, mo, d := now.Date()
	hour := now.Hour()
	hourly, hasExplicitDate := false, false
	if date != "" {
		datePart, hourPart := parseExecutionDate(date)
		if parsed, parseErr := time.Parse("2006-01-02", datePart); parseErr == nil {
			hasExplicitDate = true
			y, mo, d = parsed.Date()
			if hourPart != "" {
				hour = 0
				if h, atoiErr := strconv.Atoi(hourPart); atoiErr == nil {
					hour, hourly = h, true
				}
			}
		}
	}

	// Parse deadline.
	if strings.HasPrefix(deadline, ":") {
		dl, parseErr := time.Parse("04", strings.TrimPrefix(deadline, ":"))
		if parseErr != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("parse deadline %q: %w", deadline, parseErr)
		}
		if hourly {
			// Composite date "YYYY-MM-DDThh": data for hour hh completes in hh+1.
			hour++
		}
		breach = LocalInstant(y, mo, d, hour, dl.Minute(), loc)
		// No execution date: anchor to the next wall-clock hour whose minute
		// MM is not before now (now may be in the second pass of a repeated
		// hour, or just past a gap).
		for h := hour + 1; !hasExplicitDate && breach.Before(now); h++ {
			breach = LocalInstant(y, mo, d, h, dl.Minute(), loc)
		}
	} else {
		dl, parseErr := time.Parse("15:04", deadline)
		if parseErr != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("parse deadline %q: %w", deadline, parseErr)
		}
		breach = LocalInstant(y, mo, d, dl.Hour(), dl.Minute(), loc)
		if !hasExplicitDate && breach.Before(now) {
			// No execution date: anchor to the same wall time the next day.
			breach = LocalInstant(y, mo, d+1, dl.Hour(), dl.Minute(), loc)
		}
	}

	warning = breach.Add(-dur)
	return breach, warning, nil
}

// CalculateRelativeDeadline computes breach and warning times from sensor arrival
// plus maxDuration. Warning offset uses expectedDuration if provided, otherwise
// defaults to 25% of maxDuration.
func CalculateRelativeDeadline(arrivalAt, maxDuration, expectedDuration string) (breach, warning time.Time, err error) {
	maxDur, err := time.ParseDuration(maxDuration)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("parse maxDuration %q: %w", maxDuration, err)
	}

	arrival, err := time.Parse(time.RFC3339, arrivalAt)
	if err != nil {
		return time.Time{}, time.Time{}, fmt.Errorf("parse arrivalAt %q: %w", arrivalAt, err)
	}

	breach = arrival.Add(maxDur)

	var warningOffset time.Duration
	if expectedDuration != "" {
		warningOffset, err = time.ParseDuration(expectedDuration)
		if err != nil {
			return time.Time{}, time.Time{}, fmt.Errorf("parse expectedDuration %q: %w", expectedDuration, err)
		}
	} else {
		warningOffset = maxDur / 4
	}
	warning = breach.Add(-warningOffset)

	return breach, warning, nil
}

// parseExecutionDate splits a composite date into date and hour parts.
// "2026-03-03T10" -> ("2026-03-03", "10")
// "2026-03-03"    -> ("2026-03-03", "")
func parseExecutionDate(date string) (datePart, hourPart string) {
	if idx := strings.Index(date, "T"); idx >= 0 {
		return date[:idx], date[idx+1:]
	}
	return date, ""
}
