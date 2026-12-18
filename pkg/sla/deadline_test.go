package sla_test

import (
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/pkg/sla"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCalculateAbsoluteDeadline(t *testing.T) {
	tests := []struct {
		name             string
		date             string
		deadline         string
		expectedDuration string
		timezone         string
		now              time.Time
		wantBreach       time.Time
		wantWarning      time.Time
		wantErr          bool
		errContains      string
	}{
		{
			name:             "daily pipeline UTC",
			date:             "2026-03-28",
			deadline:         "08:00",
			expectedDuration: "30m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 28, 6, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 3, 28, 8, 0, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 28, 7, 30, 0, 0, time.UTC),
		},
		{
			name:             "hourly pipeline with offset deadline",
			date:             "2026-03-28T10",
			deadline:         ":30",
			expectedDuration: "15m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 28, 10, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 3, 28, 11, 30, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 28, 11, 15, 0, 0, time.UTC),
		},
		{
			name:             "daily pipeline America/New_York",
			date:             "2026-03-28",
			deadline:         "09:00",
			expectedDuration: "1h",
			timezone:         "America/New_York",
			now:              time.Date(2026, 3, 28, 6, 0, 0, 0, time.UTC),
			wantBreach: func() time.Time {
				loc, _ := time.LoadLocation("America/New_York")
				return time.Date(2026, 3, 28, 9, 0, 0, 0, loc)
			}(),
			wantWarning: func() time.Time {
				loc, _ := time.LoadLocation("America/New_York")
				return time.Date(2026, 3, 28, 8, 0, 0, 0, loc)
			}(),
		},
		{
			name:             "invalid deadline format",
			date:             "2026-03-28",
			deadline:         "8pm",
			expectedDuration: "30m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 28, 6, 0, 0, 0, time.UTC),
			wantErr:          true,
		},
		{
			name:             "invalid timezone",
			date:             "2026-03-28",
			deadline:         "08:00",
			expectedDuration: "30m",
			timezone:         "Mars/Olympus_Mons",
			now:              time.Date(2026, 3, 28, 6, 0, 0, 0, time.UTC),
			wantErr:          true,
		},
		{
			name:             "empty date uses now for base",
			date:             "",
			deadline:         "08:00",
			expectedDuration: "30m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 28, 6, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 3, 28, 8, 0, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 28, 7, 30, 0, 0, time.UTC),
		},
		{
			name:             "invalid expectedDuration",
			date:             "2026-03-28",
			deadline:         "08:00",
			expectedDuration: "not-a-duration",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 28, 6, 0, 0, 0, time.UTC),
			wantErr:          true,
		},
		{
			name:             "explicit date does not roll forward when deadline already passed",
			date:             "2026-06-15",
			deadline:         "14:00",
			expectedDuration: "15m",
			timezone:         "UTC",
			now:              time.Date(2026, 9, 11, 12, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 6, 15, 14, 0, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 6, 15, 13, 45, 0, 0, time.UTC),
		},
		{
			name:             "explicit hourly date does not roll forward when deadline already passed",
			date:             "2026-06-15T10",
			deadline:         ":30",
			expectedDuration: "10m",
			timezone:         "UTC",
			now:              time.Date(2026, 9, 11, 12, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 6, 15, 11, 30, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 6, 15, 11, 20, 0, 0, time.UTC),
		},
		{
			name:             "empty date rolls forward one day when deadline already passed",
			date:             "",
			deadline:         "08:00",
			expectedDuration: "30m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 28, 9, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 3, 29, 8, 0, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 29, 7, 30, 0, 0, time.UTC),
		},
		{
			name:             "empty date with minute deadline rolls forward one hour when passed",
			date:             "",
			deadline:         ":15",
			expectedDuration: "5m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 28, 9, 30, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 3, 28, 10, 15, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 28, 10, 10, 0, 0, time.UTC),
		},
		{
			name:             "empty date roll-forward preserves wall clock across DST spring forward",
			date:             "",
			deadline:         "08:00",
			expectedDuration: "30m",
			timezone:         "America/New_York",
			now:              time.Date(2026, 3, 7, 14, 0, 0, 0, time.UTC), // 09:00 EST
			wantBreach: func() time.Time {
				loc, _ := time.LoadLocation("America/New_York")
				return time.Date(2026, 3, 8, 8, 0, 0, 0, loc)
			}(),
			wantWarning: func() time.Time {
				loc, _ := time.LoadLocation("America/New_York")
				return time.Date(2026, 3, 8, 7, 30, 0, 0, loc)
			}(),
		},
		{
			name:             "midnight deadline puts the warning on the previous day",
			date:             "2030-03-01",
			deadline:         "00:30",
			expectedDuration: "1h",
			timezone:         "UTC",
			now:              time.Date(2030, 3, 1, 6, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2030, 3, 1, 0, 30, 0, 0, time.UTC),
			wantWarning:      time.Date(2030, 2, 28, 23, 30, 0, 0, time.UTC),
		},
		{
			name:             "hour 23 minute deadline rolls into the next day",
			date:             "2026-03-03T23",
			deadline:         ":30",
			expectedDuration: "10m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 3, 23, 5, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 3, 4, 0, 30, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 4, 0, 20, 0, 0, time.UTC),
		},
		{
			name:             "time of day deadline on an hourly date",
			date:             "2026-03-03T10",
			deadline:         "11:00",
			expectedDuration: "15m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 3, 10, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 3, 3, 11, 0, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 3, 10, 45, 0, 0, time.UTC),
		},
		{
			name:             "minute deadline on a daily date takes the current hour",
			date:             "2026-03-02",
			deadline:         ":30",
			expectedDuration: "10m",
			timezone:         "UTC",
			now:              time.Date(2026, 3, 2, 6, 0, 0, 0, time.UTC),
			wantBreach:       time.Date(2026, 3, 2, 6, 30, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 2, 6, 20, 0, 0, time.UTC),
		},
		// A deadline inside a spring-forward gap falls at the gap's end, and
		// one in a repeated fall-back hour at its first occurrence.
		{
			name:             "daily deadline in the gap",
			date:             "2026-03-08",
			deadline:         "02:30",
			expectedDuration: "30m",
			timezone:         "America/New_York",
			wantBreach:       time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 8, 6, 30, 0, 0, time.UTC),
		},
		{
			name:             "daily deadline in the repeated hour",
			date:             "2026-11-01",
			deadline:         "01:30",
			expectedDuration: "30m",
			timezone:         "America/New_York",
			wantBreach:       time.Date(2026, 11, 1, 5, 30, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 11, 1, 5, 0, 0, 0, time.UTC),
		},
		{
			name:             "daily deadline in the repeated hour east of UTC",
			date:             "2026-10-25",
			deadline:         "02:30",
			expectedDuration: "30m",
			timezone:         "Europe/Berlin",
			wantBreach:       time.Date(2026, 10, 25, 0, 30, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 10, 25, 0, 0, 0, 0, time.UTC),
		},
		{
			name:             "hourly deadline in an hour that does not exist",
			date:             "2026-03-08T01",
			deadline:         ":30",
			expectedDuration: "10m",
			timezone:         "America/New_York",
			wantBreach:       time.Date(2026, 3, 8, 7, 0, 0, 0, time.UTC),
			wantWarning:      time.Date(2026, 3, 8, 6, 50, 0, 0, time.UTC),
		},
		{
			name:             "hourly deadline after the repeated hour",
			date:             "2026-11-01T01",
			deadline:         ":30",
			expectedDuration: "10m",
			timezone:         "America/New_York",
			wantBreach:       time.Date(2026, 11, 1, 7, 30, 0, 0, time.UTC), // 02:30 EST
			wantWarning:      time.Date(2026, 11, 1, 7, 20, 0, 0, time.UTC),
		},
		// With no date, a minute deadline rolls forward on the wall clock to
		// the next MM that is not before now.
		{
			name:             "empty date, second pass of the repeated hour east of UTC",
			deadline:         ":30",
			expectedDuration: "10m",
			timezone:         "Europe/Berlin",
			now:              time.Date(2026, 10, 25, 1, 35, 0, 0, time.UTC), // 02:35 CET
			wantBreach:       time.Date(2026, 10, 25, 2, 30, 0, 0, time.UTC), // 03:30 CET
			wantWarning:      time.Date(2026, 10, 25, 2, 20, 0, 0, time.UTC),
		},
		{
			name:             "empty date, second pass of the repeated hour",
			deadline:         ":30",
			expectedDuration: "10m",
			timezone:         "America/New_York",
			now:              time.Date(2026, 11, 1, 6, 35, 0, 0, time.UTC), // 01:35 EST
			wantBreach:       time.Date(2026, 11, 1, 7, 30, 0, 0, time.UTC), // 02:30 EST
			wantWarning:      time.Date(2026, 11, 1, 7, 20, 0, 0, time.UTC),
		},
		{
			// 02:10 is in the half-hour gap (02:00 to 02:30) and falls at 02:30,
			// before now, so the next hour's 03:10, which exists, is the breach.
			name:             "empty date, half-hour gap, rolls to 03:10",
			deadline:         ":10",
			expectedDuration: "10m",
			timezone:         "Australia/Lord_Howe",
			now:              time.Date(2026, 10, 3, 15, 35, 0, 0, time.UTC), // 02:35 LHDT
			wantBreach:       time.Date(2026, 10, 3, 16, 10, 0, 0, time.UTC), // 03:10 LHDT
			wantWarning:      time.Date(2026, 10, 3, 16, 0, 0, 0, time.UTC),
		},
		{
			name:             "invalid minute deadline",
			date:             "2030-01-01",
			deadline:         ":XX",
			expectedDuration: "30m",
			timezone:         "UTC",
			wantErr:          true,
			errContains:      `parse deadline ":XX"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			breach, warning, err := sla.CalculateAbsoluteDeadline(
				tt.date, tt.deadline, tt.expectedDuration, tt.timezone, tt.now,
			)
			if tt.wantErr {
				require.Error(t, err)
				if tt.errContains != "" {
					assert.ErrorContains(t, err, tt.errContains)
				}
				return
			}
			require.NoError(t, err)
			assert.True(t, tt.wantBreach.Equal(breach),
				"breach: want %v, got %v", tt.wantBreach, breach)
			assert.True(t, tt.wantWarning.Equal(warning),
				"warning: want %v, got %v", tt.wantWarning, warning)
		})
	}
}

func TestCalculateRelativeDeadline(t *testing.T) {
	baseArrival := time.Date(2026, 3, 28, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name             string
		arrivalAt        string
		maxDuration      string
		expectedDuration string
		wantBreach       time.Time
		wantWarning      time.Time
		wantErr          bool
	}{
		{
			name:             "with explicit expectedDuration",
			arrivalAt:        baseArrival.Format(time.RFC3339),
			maxDuration:      "2h",
			expectedDuration: "30m",
			wantBreach:       baseArrival.Add(2 * time.Hour),                // 12:00
			wantWarning:      baseArrival.Add(2*time.Hour - 30*time.Minute), // 11:30
		},
		{
			name:             "without expectedDuration uses 25% of maxDuration",
			arrivalAt:        baseArrival.Format(time.RFC3339),
			maxDuration:      "2h",
			expectedDuration: "",
			wantBreach:       baseArrival.Add(2 * time.Hour),                // 12:00
			wantWarning:      baseArrival.Add(2*time.Hour - 30*time.Minute), // 12:00 - 25% of 2h = 11:30
		},
		{
			name:             "invalid arrivalAt",
			arrivalAt:        "not-a-timestamp",
			maxDuration:      "2h",
			expectedDuration: "",
			wantErr:          true,
		},
		{
			name:             "invalid maxDuration",
			arrivalAt:        baseArrival.Format(time.RFC3339),
			maxDuration:      "bogus",
			expectedDuration: "",
			wantErr:          true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			breach, warning, err := sla.CalculateRelativeDeadline(
				tt.arrivalAt, tt.maxDuration, tt.expectedDuration,
			)
			if tt.wantErr {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.True(t, tt.wantBreach.Equal(breach),
				"breach: want %v, got %v", tt.wantBreach, breach)
			assert.True(t, tt.wantWarning.Equal(warning),
				"warning: want %v, got %v", tt.wantWarning, warning)
		})
	}
}
