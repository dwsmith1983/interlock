package watchdog

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

const degraded = types.EventWatchdogDegraded

// badRowDeps is slaDeps with a 10m reminder for p and none for q, and a pass
// at hh:mm on the store's and handler's clock that succeeds, or fails naming
// each of wantErr.
func badRowDeps(t *testing.T, tweak ...func(*types.PipelineConfig)) (*lambda.Deps, *storetest.Mem, *slaRecorder, func(string, ...string)) {
	t.Helper()
	d, mem, rec := slaDeps(t, "", "", tweak...)
	putMapping(mem, `{"pipelines":{"p":{"criticality":"critical"},"q":{"criticality":"non-critical"}},
		"levels":{"critical":{"reminder":"10m"},"non-critical":{"reminder":"none"}}}`)
	d.Mapping = store.NewMappingCache(d.Store, time.Minute)
	now := time.Date(2026, 3, 10, 9, 0, 0, 0, time.UTC)
	d.NowFunc = func() time.Time { return now }
	d.Store.Now = d.NowFunc
	return d, mem, rec, func(hhmm string, wantErr ...string) {
		t.Helper()
		now, _ = time.Parse(time.RFC3339, slaTestDate+"T"+hhmm+":00Z")
		err := HandleWatchdog(context.Background(), d)
		if (err != nil) != (len(wantErr) > 0) {
			t.Fatalf("pass at %s: err = %v, want %q", hhmm, err, wantErr)
		}
		for _, w := range wantErr {
			if !strings.Contains(err.Error(), w) {
				t.Errorf("pass at %s: err = %v, want %q in it", hhmm, err, w)
			}
		}
	}
}

func putRunRow(mem *storetest.Mem, key string, attrs ...string) {
	mem.Put("control", sItem(append([]string{"PK", types.PipelinePK("p"), "SK", types.RunSK(key)}, attrs...)...))
}

// published is the events of type evt for pipeline id.
func published(rec *slaRecorder, evt types.EventDetailType, id string) []types.InterlockEvent {
	var out []types.InterlockEvent
	for i, e := range rec.events {
		if e == string(evt) && rec.details[i].PipelineID == id {
			out = append(out, rec.details[i])
		}
	}
	return out
}

// failProblemPuts fails the first n bad row problem writes and counts them all.
func failProblemPuts(f *storetest.FakeDynamo, n int) *int {
	tries, put := 0, f.PutItemFn
	f.PutItemFn = func(ctx context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
		if !strings.HasPrefix(skOf(in.Item), "PROBLEM#run-") {
			return put(ctx, in)
		}
		tries++
		if tries > n {
			return put(ctx, in)
		}
		return nil, errors.New("put failed")
	}
	return &tries
}

func badRowProblems(t *testing.T, d *lambda.Deps) []store.Problem {
	t.Helper()
	ps, err := d.Store.ListOpenProblems(context.Background())
	must(t, err)
	return slices.DeleteFunc(ps, func(p store.Problem) bool { return p.Type != string(degraded) })
}

// TestBadRunRow_Lifecycle: a bad key read by run reconciliation and the
// start-by, cutoff and SLA checks (reconciliation and SLA for a dry run,
// reconciliation alone for a dry run without an SLA) gives a pass, its retry
// and the next pass one WATCHDOG_DEGRADED for p. It reminds at 10m, clears
// once the row is deleted, and a row broken again alerts again.
func TestBadRunRow_Lifecycle(t *testing.T) {
	tweaks := map[string]func(*types.PipelineConfig){"live": func(*types.PipelineConfig) {}, "dry run": dryRunHTTP,
		"dry run without SLA": func(c *types.PipelineConfig) { dryRunHTTP(c); c.SLA = nil }}
	for name, tweak := range tweaks {
		t.Run(name, func(t *testing.T) {
			d, mem, rec, pass := badRowDeps(t, tweak)
			putRunRow(mem, "2026-03-10x")

			for _, at := range []string{"09:00", "09:00", "09:05"} { // a pass, its retry, the next pass
				pass(at)
			}
			got := published(rec, degraded, "p")
			if len(got) != 1 || len(published(rec, degraded, "")) != 0 || len(published(rec, types.EventAlertReminder, "p")) != 0 {
				t.Fatalf("events = %v, want one WATCHDOG_DEGRADED for p", rec.events)
			}
			e := got[0]
			if e.Detail["kind"] != "bad-run-row" || e.Detail["runKey"] != `"2026-03-10x"` || e.Detail["reason"] != "the key is not YYYY-MM-DD or YYYY-MM-DDThh" ||
				e.Message != `RUN# row "2026-03-10x" cannot be read (the key is not YYYY-MM-DD or YYYY-MM-DDThh): no run reconciliation for p, nor any check that reads the row, until it is fixed or deleted` ||
				e.Criticality != "critical" {
				t.Errorf("event = %+v, want kind, quoted key, reason, message and p's level", e)
			}
			if ps := badRowProblems(t, d); len(ps) != 1 || ps[0].RunKey != "2026-03-10x" || ps[0].Date != e.Date {
				t.Errorf("problems = %+v, want one for the row under the event's date %q", ps, e.Date)
			}

			pass("09:10")
			if r := published(rec, types.EventAlertReminder, "p"); len(r) != 1 || r[0].Detail["problemType"] != string(degraded) ||
				r[0].Detail["runKey"] != `"2026-03-10x"` || !strings.Contains(r[0].Message, `RUN# row "2026-03-10x"`) || strings.Contains(r[0].Summary, "2026-03-10x") {
				t.Fatalf("reminders = %+v, want one for the bad row", r)
			}

			must(t, d.Store.DeleteRun(context.Background(), "p", "2026-03-10x"))
			pass("09:15") // clears the problem, so the row broken again alerts again
			putRunRow(mem, "2026-03-10x")
			pass("09:16")
			if n := len(published(rec, degraded, "p")); n != 2 {
				t.Errorf("%d WATCHDOG_DEGRADED for p, want 2 (the delete clears the problem)", n)
			}
		})
	}
}

// TestBadRunRow_TwoRows: a long bad time and a long key with # and control
// bytes give one alert each, the key cut and quoted, the time in no event.
// Both clear once fixed or deleted, while q is still checked.
func TestBadRunRow_TwoRows(t *testing.T) {
	d, mem, rec, pass := badRowDeps(t)
	addPipelineCopy(t, mem, "q")
	garbage := slaTestDate + strings.Repeat("#\"\n", 40)
	putRunRow(mem, slaTestDate, "cutoffAt", strings.Repeat("y", 300))
	putRunRow(mem, garbage)

	pass("09:00")

	got := published(rec, degraded, "p")
	if len(got) != 2 {
		t.Fatalf("WATCHDOG_DEGRADED for p = %+v, want one per row", got)
	}
	if keys := []any{got[0].Detail["runKey"], got[1].Detail["runKey"]}; !slices.Contains(keys, any(strconv.Quote(garbage[:64])+"...")) ||
		!slices.Contains(keys, any(strconv.Quote(slaTestDate))) {
		t.Errorf("runKeys = %v, want the cut garbage key and %s", keys, slaTestDate)
	}
	for _, e := range got {
		if !regexp.MustCompile(`^run-[0-9a-f]{16}$`).MatchString(e.Date) || strings.Contains(e.Message, "\n") ||
			strings.Contains(fmt.Sprint(e), "yyyy") {
			t.Errorf("event %+v: want date run- and 16 hex digits, no raw key and no stored time", e)
		}
	}
	if len(published(rec, types.EventScheduleMissed, "q")) != 1 || len(published(rec, types.EventScheduleMissed, "p")) != 0 ||
		!slices.Contains(rec.schedules, lambda.SLAScheduleName("q", "cron", slaTestDate, "breach")) {
		t.Errorf("events = %v, schedules = %v, want q checked and p skipped", rec.events, rec.schedules)
	}

	putRunRow(mem, slaTestDate)
	must(t, d.Store.DeleteRun(context.Background(), "p", garbage))
	pass("09:05")
	if ps := badRowProblems(t, d); len(ps) != 0 {
		t.Fatalf("problems = %+v, want none after the fix", ps)
	}
}

// TestBadRunRow_WriteOrPublishFails: a failed problem write or publish fails
// run reconciliation, the first check to read the row, leaves no problem, is
// not retried by the later checks, and the next pass alerts.
func TestBadRunRow_WriteOrPublishFails(t *testing.T) {
	for name, fail := range map[string]func(*slaRecorder, *storetest.FakeDynamo){
		"write":   func(_ *slaRecorder, f *storetest.FakeDynamo) { failProblemPuts(f, 1) },
		"publish": func(rec *slaRecorder, _ *storetest.FakeDynamo) { rec.failEvents = 1 },
	} {
		t.Run(name, func(t *testing.T) {
			d, mem, rec, pass := badRowDeps(t)
			putRunRow(mem, "2026-03-10x")
			fail(rec, d.Store.Client.(*storetest.FakeDynamo))

			pass("09:00", "run-reconciliation")
			if ps := badRowProblems(t, d); len(ps) != 0 || len(published(rec, degraded, "p")) != 0 {
				t.Fatalf("problems = %+v, events = %v, want none open and no alert", ps, rec.events)
			}
			pass("09:05")
			if f := published(rec, degraded, ""); len(f) != 1 || f[0].Message != "watchdog checks failed: run-reconciliation" ||
				len(published(rec, degraded, "p")) != 1 || len(badRowProblems(t, d)) != 1 {
				t.Errorf("events = %v, want one run reconciliation failure and one WATCHDOG_DEGRADED for p", rec.events)
			}
		})
	}
}

// TestBadRunRow_PublishAndDeleteFail: a failed delete after a failed publish
// is returned with it.
func TestBadRunRow_PublishAndDeleteFail(t *testing.T) {
	d, mem, rec, pass := badRowDeps(t)
	putRunRow(mem, "2026-03-10x")
	rec.failEvents = 1
	d.Store.Client.(*storetest.FakeDynamo).DeleteItemFn = func(context.Context, *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
		return nil, errors.New("delete failed")
	}
	pass("09:00", "put events failed", "delete failed")
}

// TestBadRunRow_StoreFailure: with p's bad row open, failed RUN# reads for p
// fail each pass as a check-failure while q's bad row alerts once, with no
// reminder at level none. A failed clearing read alone is logged at WARN and
// the pass succeeds. p gets no new alert or reminder until its reads work.
func TestBadRunRow_StoreFailure(t *testing.T) {
	d, mem, rec, pass := badRowDeps(t)
	putRunRow(mem, "2026-03-10x")
	pass("09:00")
	addPipelineCopy(t, mem, "q")
	mem.Put("control", sItem("PK", types.PipelinePK("q"), "SK", types.RunSK("2026-03-10x")))
	fake := d.Store.Client.(*storetest.FakeDynamo)
	get, query := fake.GetItemFn, fake.QueryFn
	fake.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		if skOf(in.Key) != types.RunSK("2026-03-10x") {
			return get(ctx, in)
		}
		return nil, errors.New("get failed")
	}
	failRunQuery(fake, mem, "p")
	var logs bytes.Buffer
	d.Logger = slog.New(slog.NewTextHandler(&logs, nil))

	pass("09:05", "query failed")
	pass("09:10", "query failed")
	f := published(rec, degraded, "")
	if len(f) != 2 || f[1].Detail["kind"] != "check-failure" || !strings.Contains(f[1].Message, "missed-schedules") ||
		len(published(rec, degraded, "q")) != 1 || len(published(rec, degraded, "p")) != 1 ||
		len(published(rec, types.EventAlertReminder, "p")) != 0 || len(badRowProblems(t, d)) != 2 || !strings.Contains(logs.String(), "get failed") {
		t.Fatalf("events = %v, logs %s; want two check failures, one alert each for p and q, the read error logged", rec.events, logs.String())
	}

	fake.QueryFn = query
	logs.Reset()
	pass("09:20")
	if len(published(rec, types.EventAlertReminder, "p")) != 0 || len(published(rec, degraded, "p")) != 1 || len(badRowProblems(t, d)) != 2 ||
		!strings.Contains(logs.String(), `level=WARN msg="problem check failed, keeping the row"`) {
		t.Fatalf("events = %v, logs %s; want no reminder or alert, the problem kept, a WARN", rec.events, logs.String())
	}
	fake.GetItemFn = get
	pass("09:21")
	if len(published(rec, types.EventAlertReminder, "p")) != 1 || len(published(rec, degraded, "p")) != 1 ||
		len(published(rec, types.EventAlertReminder, "q")) != 0 || len(badRowProblems(t, d)) != 2 {
		t.Errorf("events = %v, want one reminder for p, none for q, both problems open", rec.events)
	}
}

// TestBadRunRow_Limit: with one more bad row than maxBadRunRowAlerts, a pass
// tries the limit, alerted or failed, and logs one left. The next pass alerts
// the last row.
func TestBadRunRow_Limit(t *testing.T) {
	for _, c := range []struct {
		failing, alerts int
		wantErr         []string
	}{{0, maxBadRunRowAlerts, nil}, {maxBadRunRowAlerts + 1, 0, []string{"put failed"}}} {
		d, mem, rec, pass := badRowDeps(t)
		for i := range maxBadRunRowAlerts + 1 {
			putRunRow(mem, fmt.Sprintf("%sx%02d", slaTestDate, i))
		}
		tries := failProblemPuts(d.Store.Client.(*storetest.FakeDynamo), c.failing)
		var logs bytes.Buffer
		d.Logger = slog.New(slog.NewTextHandler(&logs, nil))

		pass("09:00", c.wantErr...)
		if n := len(published(rec, degraded, "p")); *tries != maxBadRunRowAlerts || n != c.alerts || !strings.Contains(logs.String(), "left=1") {
			t.Fatalf("failing %d: %d tries, %d alerts, logs %s; want %d tries, %d alerts, left=1", c.failing, *tries, n, logs.String(), maxBadRunRowAlerts, c.alerts)
		}
		if c.failing == 0 {
			pass("09:05")
			if n := len(published(rec, degraded, "p")); n != maxBadRunRowAlerts+1 {
				t.Errorf("%d alerts, want the last row alerted on the next pass", n)
			}
		}
	}
}

type multiErr []error // a joined error that may hold nil

func (m multiErr) Error() string   { return "multi" }
func (m multiErr) Unwrap() []error { return m }

// TestSplitBadRunRows: bad rows are found under fmt.Errorf and a joined error,
// and a nil in the tree is skipped.
func TestSplitBadRunRows(t *testing.T) {
	a, b, other := &store.BadRunRowError{RunKey: "a"}, &store.BadRunRowError{RunKey: "b"}, errors.New("other")
	if bad, rest := splitBadRunRows(fmt.Errorf("x: %w", multiErr{fmt.Errorf("y: %w", a), nil, b, other})); !slices.Equal(bad, []*store.BadRunRowError{a, b}) || !slices.Equal(rest, []error{other}) {
		t.Errorf("bad = %v, rest = %v, want a and b, and other", bad, rest)
	}
}
