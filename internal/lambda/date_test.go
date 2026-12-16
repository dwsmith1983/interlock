package lambda

import (
	"strings"
	"testing"
)

func TestIsValidExecutionDate(t *testing.T) {
	for date, want := range map[string]bool{
		"2026-03-07": true, "2026-03-07T00": true, "2026-03-07T23": true,
		"2026-13-45": false, "2026-03-07T24": false, "2026-03-07T5": false, "2026-03-07T+7": false, "2026-03-07T-1": false, "20260307": false, "": false, "x": false,
	} {
		if got := IsValidExecutionDate(date); got != want {
			t.Errorf("IsValidExecutionDate(%q) = %v, want %v", date, got, want)
		}
	}
}

// TestResolveExecutionDate: the run date comes from the row's date and hour
// fields only. A row with no date, a date that is not a YYYY-MM-DD or
// YYYYMMDD string, or a present hour that is not a string 00 to 23 names no
// run date, and the defect's code keys its SENSOR_INVALID marker.
func TestResolveExecutionDate(t *testing.T) {
	tests := []struct {
		name       string
		data       map[string]interface{}
		want       string
		wantCode   string
		wantReason string
	}{
		{name: "dashed date", data: map[string]interface{}{"date": "2026-03-03"}, want: "2026-03-03"},
		{name: "compact date", data: map[string]interface{}{"date": "20260303"}, want: "2026-03-03"},
		{name: "compact date and hour", data: map[string]interface{}{"date": "20260303", "hour": "10", "complete": true}, want: "2026-03-03T10"},
		{name: "dashed date and hour", data: map[string]interface{}{"date": "2026-03-03", "hour": "00"}, want: "2026-03-03T00"},
		{name: "hour 23", data: map[string]interface{}{"date": "2026-03-03", "hour": "23"}, want: "2026-03-03T23"},
		{name: "empty hour is absent", data: map[string]interface{}{"date": "2026-03-03", "hour": ""}, want: "2026-03-03"},
		{name: "null hour is absent", data: map[string]interface{}{"date": "2026-03-03", "hour": nil}, want: "2026-03-03"},
		{name: "no fields", data: map[string]interface{}{"complete": true}, wantCode: DateDefectMissingDate,
			wantReason: "the row has no date field"},
		{name: "nil data", data: nil, wantCode: DateDefectMissingDate, wantReason: "the row has no date field"},
		{name: "empty date", data: map[string]interface{}{"date": ""}, wantCode: DateDefectMissingDate,
			wantReason: "the row has no date field"},
		{name: "number date", data: map[string]interface{}{"date": float64(20260303)}, wantCode: DateDefectBadDate,
			wantReason: "date is a DynamoDB Number; write date as a string, YYYY-MM-DD or YYYYMMDD"},
		{name: "bool date", data: map[string]interface{}{"date": true}, wantCode: DateDefectBadDate,
			wantReason: "date is not a string; write date as a string, YYYY-MM-DD or YYYYMMDD"},
		{name: "unparseable date", data: map[string]interface{}{"date": "not-a-date"}, wantCode: DateDefectBadDate,
			wantReason: `date "not-a-date" is not YYYY-MM-DD or YYYYMMDD`},
		{name: "impossible date", data: map[string]interface{}{"date": "2026-13-45"}, wantCode: DateDefectBadDate,
			wantReason: `date "2026-13-45" is not YYYY-MM-DD or YYYYMMDD`},
		{name: "long date cut", data: map[string]interface{}{"date": strings.Repeat("9", 5000)}, wantCode: DateDefectBadDate,
			wantReason: `date "` + strings.Repeat("9", 64) + `"... is not YYYY-MM-DD or YYYYMMDD`},
		{name: "long date cut inside a rune", data: map[string]interface{}{"date": strings.Repeat("a", 63) + "é and more"}, wantCode: DateDefectBadDate,
			wantReason: `date "` + strings.Repeat("a", 63) + `"... is not YYYY-MM-DD or YYYYMMDD`},
		{name: "date with an hour", data: map[string]interface{}{"date": "2026-03-03T10"}, wantCode: DateDefectBadDate,
			wantReason: `date "2026-03-03T10" is not YYYY-MM-DD or YYYYMMDD`},
		{name: "bad date with hour", data: map[string]interface{}{"date": "x", "hour": "99"}, wantCode: DateDefectBadDate,
			wantReason: `date "x" is not YYYY-MM-DD or YYYYMMDD`},
		{name: "hour 24", data: map[string]interface{}{"date": "20260303", "hour": "24"}, wantCode: DateDefectBadHour,
			wantReason: `hour "24" is not 00 to 23`},
		{name: "one digit hour", data: map[string]interface{}{"date": "20260303", "hour": "5"}, wantCode: DateDefectBadHour,
			wantReason: `hour "5" is not 00 to 23`},
		{name: "signed hour", data: map[string]interface{}{"date": "20260303", "hour": "+5"}, wantCode: DateDefectBadHour,
			wantReason: `hour "+5" is not 00 to 23`},
		{name: "letters hour", data: map[string]interface{}{"date": "20260303", "hour": "ab"}, wantCode: DateDefectBadHour,
			wantReason: `hour "ab" is not 00 to 23`},
		{name: "number hour", data: map[string]interface{}{"date": "20260303", "hour": float64(5)}, wantCode: DateDefectBadHour,
			wantReason: "hour is not a string; write hour as a string, 00 to 23"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, defect := ResolveExecutionDate(tt.data)
			if tt.wantCode == "" {
				if got != tt.want || defect != nil {
					t.Fatalf("ResolveExecutionDate = %q, %+v; want %q and no defect", got, defect, tt.want)
				}
				return
			}
			if got != "" || defect == nil || defect.Code != tt.wantCode || defect.Reason != tt.wantReason {
				t.Fatalf("ResolveExecutionDate = %q, %+v; want no date and %s: %s", got, defect, tt.wantCode, tt.wantReason)
			}
		})
	}
}
