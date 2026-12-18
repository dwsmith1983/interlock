package store_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
	"github.com/dwsmith1983/interlock/pkg/validation"
)

func sAttr(v string) ddbtypes.AttributeValue { return &ddbtypes.AttributeValueMemberS{Value: v} }

// configRow is a CONFIG row with the given PK and config attribute (none when nil).
func configRow(pk string, config ddbtypes.AttributeValue) map[string]ddbtypes.AttributeValue {
	item := storetest.ConfigRow(pk, "")
	if config != nil {
		item["config"] = config
	}
	return item
}

// validConfig is a CONFIG attribute that passes validation for pipeline id.
func validConfig(id string) string {
	return `{"pipeline":{"id":"` + id + `"},"job":{"type":"glue","config":{"jobName":"etl"}},"schedule":{"cron":"0 6 * * *","trigger":{"key":"upstream","check":"exists","cutoff":"23:59","cutoffDayOffset":7}}}`
}

func shortSHA(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}

// TestListConfigs_SkipsBadRows: one team's bad CONFIG row must not hide every
// other pipeline. Each bad row comes back as one rejection, the rest load.
func TestListConfigs_SkipsBadRows(t *testing.T) {
	bad := []struct {
		name, pk, wantID, wantReason string
		config                       ddbtypes.AttributeValue
	}{
		{"PK without prefix", "ORPHAN", "", "invalid PK", sAttr(`{"pipeline":{"id":"x"}}`)},
		{"PK prefix only", "PIPELINE#", "", "invalid PK", sAttr(`{}`)},
		{"config missing", types.PipelinePK("no-config"), "no-config", "config attribute missing", nil},
		{"config not a string", types.PipelinePK("num-config"), "num-config", "config is not a string", &ddbtypes.AttributeValueMemberN{Value: "1"}},
		{"bad JSON", types.PipelinePK("bad-json"), "bad-json", "unmarshal config", sAttr(`{not valid`)},
		{"JSON type mismatch", types.PipelinePK("type-mismatch"), "type-mismatch", "unmarshal config", sAttr(`{"job":{"maxRetries":"3"}}`)},
		{"PK id differs from pipeline.id", types.PipelinePK("pk-id"), "pk-id", `PK id "pk-id" does not match pipeline.id "other"`, sAttr(`{"pipeline":{"id":"other"}}`)},
		{"bad PK id, good pipeline.id", types.PipelinePK("bad.id"), "bad.id", `PK id "bad.id" does not match pipeline.id "bad-id"`, sAttr(`{"pipeline":{"id":"bad-id"}}`)},
		{"pipeline.id missing", types.PipelinePK("no-id"), "no-id", `PK id "no-id" does not match pipeline.id ""`, sAttr(`{}`)},
		{"pipeline.id breaks the rule", types.PipelinePK("a.b"), "a.b", `pipeline.id "a.b"`, sAttr(`{"pipeline":{"id":"a.b"}}`)},
	}
	fake, mem := storetest.NewMem()
	for _, id := range []string{"good-a", "good-b"} {
		mem.Put("control", configRow(types.PipelinePK(id), sAttr(validConfig(id))))
	}
	for _, b := range bad {
		mem.Put("control", configRow(b.pk, b.config))
	}

	configs, rejected, err := storetest.NewStore(fake).ListConfigs(context.Background())
	if err != nil {
		t.Fatalf("ListConfigs: %v", err)
	}
	if len(configs) != 2 || configs["good-a"] == nil || configs["good-b"] == nil {
		t.Fatalf("configs = %v, want good-a and good-b", configs)
	}
	if len(rejected) != len(bad) {
		t.Fatalf("rejected = %+v, want %d rows", rejected, len(bad))
	}
	for _, b := range bad {
		i := slices.IndexFunc(rejected, func(r store.RejectedConfig) bool { return r.PK == b.pk })
		if i < 0 {
			t.Errorf("%s: no rejection for PK %q", b.name, b.pk)
			continue
		}
		r, wantHash := rejected[i], ""
		if s, ok := b.config.(*ddbtypes.AttributeValueMemberS); ok {
			wantHash = shortSHA(s.Value)
		}
		if r.PipelineID != b.wantID || !strings.Contains(r.Reason, b.wantReason) || r.Hash != wantHash {
			t.Errorf("%s: rejection = %+v, want id %q, reason containing %q, hash %q", b.name, r, b.wantID, b.wantReason, wantHash)
		}
	}
}

// TestListConfigs_ReadsLiveIndex: configs come from the live index, so a
// CONFIG row without live = CONFIG is not loaded, not even as a rejection,
// while a rejected row on the index is still reported.
func TestListConfigs_ReadsLiveIndex(t *testing.T) {
	fake, mem := storetest.NewMem()
	mem.Put("control", configRow(types.PipelinePK("indexed"), sAttr(validConfig("indexed"))))
	mem.Put("control", configRow(types.PipelinePK("broken"), sAttr(`{`)))
	noLive, otherLive := configRow(types.PipelinePK("no-live"), sAttr(validConfig("no-live"))), configRow(types.PipelinePK("other-live"), sAttr(validConfig("other-live")))
	delete(noLive, types.LiveAttr)
	otherLive[types.LiveAttr] = sAttr("RUNNING")
	mem.Put("control", noLive)
	mem.Put("control", otherLive)
	var queries []dynamodb.QueryInput
	memQuery := fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		queries = append(queries, *in)
		return memQuery(ctx, in)
	}

	configs, rejected, err := storetest.NewStore(fake).ListConfigs(context.Background())
	if err != nil {
		t.Fatalf("ListConfigs: %v", err)
	}
	if len(configs) != 1 || configs["indexed"] == nil {
		t.Errorf("configs = %v, want indexed only", configs)
	}
	if len(rejected) != 1 || rejected[0].PipelineID != "broken" {
		t.Errorf("rejected = %+v, want broken only", rejected)
	}
	if len(queries) != 1 || aws.ToString(queries[0].IndexName) != types.LiveIndex || aws.ToBool(queries[0].ConsistentRead) {
		t.Errorf("queries = %+v, want one eventually consistent Query on the live index", queries)
	}
}

// TestListConfigs_Pages: a result over several pages is read to the end, so
// each page starts where the last one stopped.
func TestListConfigs_Pages(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, id := range []string{"a", "b", "c"} {
		mem.Put("control", configRow(types.PipelinePK(id), sAttr(validConfig(id))))
	}
	pages, memQuery := 0, fake.QueryFn
	fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		pages++
		if pages > 3 { // a page that restarts at the first row never ends
			return nil, fmt.Errorf("page %d of 3 rows", pages)
		}
		in.Limit = aws.Int32(1)
		return memQuery(ctx, in)
	}

	configs, _, err := storetest.NewStore(fake).ListConfigs(context.Background())
	if err != nil || len(configs) != 3 || pages != 3 {
		t.Fatalf("ListConfigs = %v, %v over %d pages, want a, b and c over 3", configs, err, pages)
	}
}

// TestConfigCache_RejectsInvalidConfig: a config that parses but fails
// validation is rejected like a malformed one, so every Lambda sees the same
// set of pipelines.
func TestConfigCache_RejectsInvalidConfig(t *testing.T) {
	fake, mem := storetest.NewMem()
	invalid := strings.Replace(validConfig("bad"), `"job":{`, `"job":{"maxRetries":11,`, 1)
	noCutoff := `{"pipeline":{"id":"no-cutoff"},"job":{"type":"glue","config":{"jobName":"etl"}},"schedule":{"cron":"0 6 * * *","trigger":{"key":"upstream","check":"exists"}}}`
	noJobType := `{"pipeline":{"id":"no-job-type"},"schedule":{"cron":"0 6 * * *","trigger":{"key":"upstream","check":"exists","cutoff":"23:59","cutoffDayOffset":7}}}`
	noTrigger := `{"pipeline":{"id":"no-trigger"},"job":{"type":"glue","config":{"jobName":"etl"}},"schedule":{"cron":"0 6 * * *"}}`
	noSchedule := `{"pipeline":{"id":"no-schedule"},"job":{"type":"glue","config":{"jobName":"etl"}},"schedule":{"trigger":{"key":"upstream","check":"exists","cutoff":"23:59","cutoffDayOffset":7}}}`
	mem.Put("control", configRow(types.PipelinePK("good"), sAttr(validConfig("good"))))
	mem.Put("control", configRow(types.PipelinePK("bad"), sAttr(invalid)))
	mem.Put("control", configRow(types.PipelinePK("no-cutoff"), sAttr(noCutoff)))
	mem.Put("control", configRow(types.PipelinePK("no-job-type"), sAttr(noJobType)))
	mem.Put("control", configRow(types.PipelinePK("no-trigger"), sAttr(noTrigger)))
	mem.Put("control", configRow(types.PipelinePK("no-schedule"), sAttr(noSchedule)))
	cache := store.NewConfigCache(storetest.NewStore(fake), time.Minute)
	ctx := context.Background()

	all, err := cache.GetAll(ctx)
	if err != nil || len(all) != 1 || all["good"] == nil {
		t.Fatalf("GetAll = %v, %v, want only good", all, err)
	}
	if cfg, err := cache.Get(ctx, "bad"); cfg != nil || err != nil {
		t.Fatalf("Get(bad) = %v, %v, want nil, nil", cfg, err)
	}
	rejected, err := cache.Rejected(ctx)
	want := []store.RejectedConfig{
		{PK: types.PipelinePK("bad"), PipelineID: "bad", Reason: "job.maxRetries 11 out of range [0,10]", Hash: shortSHA(invalid)},
		{PK: types.PipelinePK("no-cutoff"), PipelineID: "no-cutoff", Reason: "schedule.trigger.cutoff is required", Hash: shortSHA(noCutoff)},
		{PK: types.PipelinePK("no-job-type"), PipelineID: "no-job-type", Reason: "job.type is required", Hash: shortSHA(noJobType)},
		{PK: types.PipelinePK("no-schedule"), PipelineID: "no-schedule", Reason: "schedule.cron or schedule.include is required: Interlock watches each run against its expected times", Hash: shortSHA(noSchedule)},
		{PK: types.PipelinePK("no-trigger"), PipelineID: "no-trigger", Reason: "schedule.trigger is required", Hash: shortSHA(noTrigger)},
	}
	if err != nil || !slices.Equal(rejected, want) {
		t.Fatalf("Rejected = %+v, %v, want %+v", rejected, err, want)
	}
	rejected[0].Reason = "mutated"
	if again, _ := cache.Rejected(ctx); again[0].Reason == "mutated" {
		t.Error("Rejected returned the cached slice, want a copy")
	}
}

// TestListConfigs_RejectsWindowsLongerThanExecutionTimeout: with
// SFN_TIMEOUT_SECONDS set, a row whose evaluation and poll windows and retry
// delay do not fit the execution timeout is rejected and the pipeline beside it
// loads. Unset, not a number or not positive, the timeout is unknown and the
// row loads.
func TestListConfigs_RejectsWindowsLongerThanExecutionTimeout(t *testing.T) {
	long := strings.Replace(validConfig("long"), `"schedule":{`, `"schedule":{"evaluation":{"window":"6h"},`, 1)
	const reason = "schedule.evaluation.window 6h0m0s plus job.jobPollWindowSeconds 3600 (default) plus the longest retry delay 1m0s exceeds the Step Functions execution timeout 4h0m0s (sfn_timeout_seconds)"
	tests := []struct {
		name, timeout string
		unset         bool
		wantRejected  []store.RejectedConfig
	}{
		{"timeout 14400", "14400", false, []store.RejectedConfig{{PK: types.PipelinePK("long"), PipelineID: "long", Reason: reason, Hash: shortSHA(long)}}},
		{"timeout 25260 fits exactly", "25260", false, nil},
		{"unset", "", true, nil},
		{"empty", "", false, nil},
		{"not a number", "4h", false, nil},
		{"zero", "0", false, nil},
		{"negative", "-14400", false, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("SFN_TIMEOUT_SECONDS", tt.timeout)
			if tt.unset {
				if err := os.Unsetenv("SFN_TIMEOUT_SECONDS"); err != nil {
					t.Fatalf("unset SFN_TIMEOUT_SECONDS: %v", err)
				}
			}
			fake, mem := storetest.NewMem()
			mem.Put("control", configRow(types.PipelinePK("good"), sAttr(validConfig("good"))))
			mem.Put("control", configRow(types.PipelinePK("long"), sAttr(long)))

			configs, rejected, err := storetest.NewStore(fake).ListConfigs(context.Background())
			if err != nil {
				t.Fatalf("ListConfigs: %v", err)
			}
			if configs["good"] == nil || (configs["long"] == nil) != (tt.wantRejected != nil) {
				t.Errorf("configs = %v, want good, and long only when not rejected", configs)
			}
			if !slices.Equal(rejected, tt.wantRejected) {
				t.Errorf("rejected = %+v, want %+v", rejected, tt.wantRejected)
			}
		})
	}
}

// TestConfigCache_LogsRejectionsAndHoldsWithNoneAccepted: each refresh warns
// once per rejected row, so a skipped config is never silent, and a cache
// that accepted nothing still holds until its TTL instead of rescanning.
func TestConfigCache_LogsRejectionsAndHoldsWithNoneAccepted(t *testing.T) {
	fake, mem := storetest.NewMem()
	mem.Put("control", configRow(types.PipelinePK("broken"), sAttr(`{`)))
	mem.Put("control", configRow("ORPHAN", nil))
	s := storetest.NewStore(fake)
	now := time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	var buf bytes.Buffer
	cache := store.NewConfigCache(s, time.Minute)
	cache.Logger = slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
		if a.Key == slog.TimeKey {
			return slog.Attr{}
		}
		return a
	}}))
	const msg = `level=WARN msg="pipeline config rejected, skipping" `
	perRefresh := msg + `pk=ORPHAN pipelineId="" reason="invalid PK \"ORPHAN\"" hash=""` + "\n" +
		msg + `pk=PIPELINE#broken pipelineId=broken reason="unmarshal config: unexpected end of JSON input" hash=` + shortSHA(`{`) + "\n"

	for _, step := range []struct {
		advance   time.Duration
		refreshes int
	}{{0, 1}, {30 * time.Second, 1}, {31 * time.Second, 2}} {
		now = now.Add(step.advance)
		if all, err := cache.GetAll(context.Background()); err != nil || len(all) != 0 {
			t.Fatalf("GetAll = %v, %v, want empty", all, err)
		}
		if got, want := buf.String(), strings.Repeat(perRefresh, step.refreshes); got != want {
			t.Fatalf("after +%s: logged\n%s\nwant\n%s", step.advance, got, want)
		}
	}
}

// TestListConfigs_CutsLongReason: a rejection reason is cut to 1 KB on a rune
// boundary, so a huge config cannot make a huge log line or alert.
func TestListConfigs_CutsLongReason(t *testing.T) {
	cfg := types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "long"},
		Job:      types.JobConfig{Type: types.TriggerGlue, Config: map[string]interface{}{"jobName": "etl"}},
		Schedule: types.ScheduleConfig{Include: &types.InclusionConfig{Dates: []string{"x" + strings.Repeat("é", 600)}},
			Trigger: &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}},
	}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	full := strings.Join(validation.ValidatePipelineConfig(&cfg), "; ")
	if len(full) <= 1024 || utf8.RuneStart(full[1024]) {
		t.Fatalf("fixture reason is %d bytes, want over 1024 with byte 1024 inside a rune", len(full))
	}
	fake, mem := storetest.NewMem()
	mem.Put("control", configRow(types.PipelinePK("long"), sAttr(string(data))))

	_, rejected, err := storetest.NewStore(fake).ListConfigs(context.Background())
	if err != nil || len(rejected) != 1 {
		t.Fatalf("ListConfigs = %+v, %v, want one rejection", rejected, err)
	}
	if want := full[:1023]; rejected[0].Reason != want {
		t.Fatalf("reason = %d bytes %q..., want the first 1023 bytes (the rune boundary before 1024)", len(rejected[0].Reason), rejected[0].Reason[:40])
	}
}
