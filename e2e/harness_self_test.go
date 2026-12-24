//go:build e2e

package e2e

import (
	"slices"
	"strings"
	"testing"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestOfDate: a wait reads the items of its date and the dateless ones. A
// stray item of another date of the same pipeline is left out of events,
// alerts and SNS summaries alike, an empty date keeps only the dateless, and
// the items passed in are left as they were.
func TestOfDate(t *testing.T) {
	const id, date, other = "of-date", "2026-03-10", "2026-03-11"
	missed, invalid := string(types.EventScheduleMissed), string(types.EventSensorInvalid)
	evs := []event{{Type: missed, Date: date}, {Type: missed, Date: other}, {Type: invalid}}
	if got := eventTypes(ofDate(evs, date, eventDate)); !slices.Equal(got, []string{missed, invalid}) {
		t.Errorf("events of %s = %v, want %s and the dateless %s", date, got, missed, invalid)
	}
	if got := eventTypes(ofDate(evs, "", eventDate)); !slices.Equal(got, []string{invalid}) {
		t.Errorf("dateless events = %v, want only %s", got, invalid)
	}
	if evs[1].Date != other || evs[2].Type != invalid {
		t.Errorf("events after ofDate = %+v, want them left as they were", evs)
	}
	as := []alert{{id, other, missed}, {id, date, missed}, {id, "", invalid}}
	if got, want := ofDate(as, date, alertDate), []alert{{id, date, missed}, {id, "", invalid}}; !slices.Equal(got, want) {
		t.Errorf("alerts of %s = %+v, want %+v", date, got, want)
	}
	summary := snsSummary(types.LevelCritical, id, missed, date)
	for s, want := range map[string]string{
		summary: date,
		snsSummary(types.LevelCritical, id, missed, other):                   other,
		strings.Replace(summary, " key=", " (open 10m, reminder 1) key=", 1): date,
		"CRITICAL " + id + " " + invalid:                                     "",
	} {
		if got := summaryDate(s); got != want {
			t.Errorf("summaryDate(%q) = %q, want %q", s, got, want)
		}
	}
}

// TestPutConfigCleanup: when a scenario ends, the cleanup putConfig
// registered has deleted its pipeline's CONFIG, RUN# and PROBLEM# rows, and
// left the row of a pipeline whose ID only starts with the same text.
func TestPutConfigCleanup(t *testing.T) {
	const id, other, date = "config-cleanup", "config-cleanup-other", "2026-01-01"
	t.Cleanup(func() { deleteControlRow(t, types.PipelinePK(other), types.RunSK(date)) })
	t.Run("scenario", func(t *testing.T) {
		putConfig(t, scenarioConfig(id))
		putRunDate(t, id, date)
		putItem(t, map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(id)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.ProblemSK(date, string(types.EventScheduleMissed))},
		})
		putRunDate(t, other, date)
		if sks, err := controlSortKeys(id); err != nil || len(sks) != 3 {
			t.Fatalf("rows of %s = %v (%v), want CONFIG, PROBLEM# and RUN#", id, sks, err)
		}
	})
	if sks, err := controlSortKeys(id); err != nil || len(sks) != 0 {
		t.Errorf("rows of %s after its cleanup = %v (%v), want none", id, sks, err)
	}
	if sks, err := controlSortKeys(other); err != nil || !slices.Equal(sks, []string{types.RunSK(date)}) {
		t.Errorf("rows of %s = %v (%v), want its RUN# row", other, sks, err)
	}
}
