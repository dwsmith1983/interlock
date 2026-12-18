package store

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// seedConfig inserts a CONFIG row into the mock for the given pipeline, with
// a daily cron, a trigger that has a cutoff and a glue job when cfg has none,
// so the row passes validation.
func seedConfig(mock *mockDDB, cfg types.PipelineConfig) {
	if cfg.Schedule.Cron == "" && cfg.Schedule.Include == nil {
		cfg.Schedule.Cron = "0 6 * * *"
	}
	if cfg.Schedule.Trigger == nil {
		cfg.Schedule.Trigger = &types.TriggerCondition{Key: "upstream", Check: types.CheckExists, Cutoff: "23:59", CutoffDayOffset: 7}
	}
	if cfg.Job.Type == "" {
		cfg.Job = types.JobConfig{Type: types.TriggerGlue, Config: map[string]interface{}{"jobName": "etl"}}
	}
	data, _ := json.Marshal(cfg)
	mock.putRaw("control", map[string]ddbtypes.AttributeValue{
		"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(cfg.Pipeline.ID)},
		"SK":     &ddbtypes.AttributeValueMemberS{Value: types.ConfigSK},
		"config": &ddbtypes.AttributeValueMemberS{Value: string(data)},
		"live":   &ddbtypes.AttributeValueMemberS{Value: types.LiveConfig},
	})
}

func TestListConfigs_MultipleConfigs(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipeline-a", Owner: "team-a"},
	})
	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipeline-b", Owner: "team-b"},
	})

	// Also seed a non-CONFIG row to verify filtering.
	mock.putRaw("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK("pipeline-a")},
		"SK": &ddbtypes.AttributeValueMemberS{Value: types.SensorSK("upstream")},
		"data": &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{
			"status": &ddbtypes.AttributeValueMemberS{Value: "done"},
		}},
	})

	configs, _, err := s.ListConfigs(context.Background())
	if err != nil {
		t.Fatalf("ListConfigs: %v", err)
	}
	if len(configs) != 2 {
		t.Fatalf("len(configs) = %d, want 2", len(configs))
	}
	if configs["pipeline-a"].Pipeline.Owner != "team-a" {
		t.Errorf("pipeline-a owner = %q, want %q", configs["pipeline-a"].Pipeline.Owner, "team-a")
	}
	if configs["pipeline-b"].Pipeline.Owner != "team-b" {
		t.Errorf("pipeline-b owner = %q, want %q", configs["pipeline-b"].Pipeline.Owner, "team-b")
	}
}

func TestListConfigs_Empty(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	configs, _, err := s.ListConfigs(context.Background())
	if err != nil {
		t.Fatalf("ListConfigs: %v", err)
	}
	if len(configs) != 0 {
		t.Fatalf("len(configs) = %d, want 0", len(configs))
	}
}

func TestListConfigs_DynamoError(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	injected := errors.New("query throttled")
	mock.errFn = errOnOp("Query", injected)

	_, _, err := s.ListConfigs(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !errors.Is(err, injected) {
		t.Errorf("expected wrapped injected error, got: %v", err)
	}
	if !strings.Contains(err.Error(), "query configs") {
		t.Errorf("expected context in error message, got: %v", err)
	}
}

// --- ConfigCache tests ---

func TestConfigCache_GetAll_Fresh(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipe-1", Owner: "team-1"},
	})
	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipe-2", Owner: "team-2"},
	})

	cache := NewConfigCache(s, 5*time.Minute)

	configs, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("GetAll: %v", err)
	}
	if len(configs) != 2 {
		t.Fatalf("len(configs) = %d, want 2", len(configs))
	}
	if configs["pipe-1"].Pipeline.Owner != "team-1" {
		t.Errorf("pipe-1 owner = %q, want %q", configs["pipe-1"].Pipeline.Owner, "team-1")
	}
	if configs["pipe-2"].Pipeline.Owner != "team-2" {
		t.Errorf("pipe-2 owner = %q, want %q", configs["pipe-2"].Pipeline.Owner, "team-2")
	}
}

func TestConfigCache_GetAll_Cached(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipe-1"},
	})

	cache := NewConfigCache(s, 5*time.Minute)

	// First call loads from store.
	configs1, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("first GetAll: %v", err)
	}
	if len(configs1) != 1 {
		t.Fatalf("first GetAll: len = %d, want 1", len(configs1))
	}

	// Track scan calls by injecting an error on the next Scan.
	var scanCount int32
	origErrFn := mock.errFn
	mock.errFn = func(op string) error {
		if op == "Scan" {
			atomic.AddInt32(&scanCount, 1)
		}
		if origErrFn != nil {
			return origErrFn(op)
		}
		return nil
	}

	// Second call should use cache (no additional Scan).
	configs2, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("second GetAll: %v", err)
	}
	if len(configs2) != 1 {
		t.Fatalf("second GetAll: len = %d, want 1", len(configs2))
	}

	if atomic.LoadInt32(&scanCount) != 0 {
		t.Errorf("expected 0 additional scans, got %d", scanCount)
	}
}

func TestConfigCache_GetAll_Stale(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipe-1"},
	})

	cache := NewConfigCache(s, 1*time.Millisecond)

	// First load.
	configs1, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("first GetAll: %v", err)
	}
	if len(configs1) != 1 {
		t.Fatalf("first GetAll: len = %d, want 1", len(configs1))
	}

	// Wait for TTL to expire.
	time.Sleep(5 * time.Millisecond)

	// Add another pipeline while cache is stale.
	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipe-2"},
	})

	// Second call should re-scan and find both pipelines.
	configs2, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("second GetAll: %v", err)
	}
	if len(configs2) != 2 {
		t.Fatalf("second GetAll: len = %d, want 2", len(configs2))
	}
}

func TestConfigCache_Get_SinglePipeline(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "target", Owner: "found-it"},
	})
	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "other", Owner: "not-this"},
	})

	cache := NewConfigCache(s, 5*time.Minute)

	cfg, err := cache.Get(context.Background(), "target")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if cfg == nil {
		t.Fatal("expected non-nil config")
		return
	}
	if cfg.Pipeline.Owner != "found-it" {
		t.Errorf("owner = %q, want %q", cfg.Pipeline.Owner, "found-it")
	}
}

func TestConfigCache_Get_NotFound(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "exists"},
	})

	cache := NewConfigCache(s, 5*time.Minute)

	cfg, err := cache.Get(context.Background(), "nonexistent")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if cfg != nil {
		t.Errorf("expected nil for unknown pipeline, got %+v", cfg)
	}
}

func TestConfigCache_Invalidate(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipe-1"},
	})

	cache := NewConfigCache(s, 5*time.Minute)

	// Load initial data.
	configs1, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("first GetAll: %v", err)
	}
	if len(configs1) != 1 {
		t.Fatalf("first GetAll: len = %d, want 1", len(configs1))
	}

	// Add another pipeline.
	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipe-2"},
	})

	// Without invalidation, cache should still return 1.
	configs2, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("second GetAll: %v", err)
	}
	if len(configs2) != 1 {
		t.Fatalf("second GetAll (before invalidate): len = %d, want 1", len(configs2))
	}

	// Invalidate and verify re-scan picks up the new pipeline.
	cache.Invalidate()

	configs3, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("third GetAll: %v", err)
	}
	if len(configs3) != 2 {
		t.Fatalf("third GetAll (after invalidate): len = %d, want 2", len(configs3))
	}
}

func TestConfigCache_ConcurrentAccess(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "concurrent-pipe"},
	})

	cache := NewConfigCache(s, 5*time.Minute)

	const goroutines = 10
	var wg sync.WaitGroup
	errs := make([]error, goroutines)
	results := make([]map[string]*types.PipelineConfig, goroutines)

	wg.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func(idx int) {
			defer wg.Done()
			configs, err := cache.GetAll(context.Background())
			errs[idx] = err
			results[idx] = configs
		}(i)
	}
	wg.Wait()

	for i := 0; i < goroutines; i++ {
		if errs[i] != nil {
			t.Errorf("goroutine %d: %v", i, errs[i])
		}
		if len(results[i]) != 1 {
			t.Errorf("goroutine %d: len = %d, want 1", i, len(results[i]))
		}
	}
}

func TestConfigCache_ScanError(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	injected := errors.New("dynamo unavailable")
	mock.errFn = errOnOp("Query", injected)

	cache := NewConfigCache(s, 5*time.Minute)

	_, err := cache.GetAll(context.Background())
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !errors.Is(err, injected) {
		t.Errorf("expected wrapped injected error, got: %v", err)
	}
}

func TestConfigCache_GetAll_ReturnsDeepCopy(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "pipe-1", Owner: "original-owner"},
	})

	cache := NewConfigCache(s, 5*time.Minute)

	// First call: get the configs and mutate the returned map.
	configs1, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("first GetAll: %v", err)
	}

	// Mutate the returned map: change a value and add a new key.
	configs1["pipe-1"].Pipeline.Owner = "mutated"
	configs1["injected"] = &types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "injected"},
	}

	// Second call: the cache must be unaffected by the mutations above.
	configs2, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("second GetAll: %v", err)
	}

	if _, ok := configs2["injected"]; ok {
		t.Error("injected key should not appear in cached result")
	}
	if configs2["pipe-1"].Pipeline.Owner != "original-owner" {
		t.Errorf("owner = %q, want %q (cache was mutated)", configs2["pipe-1"].Pipeline.Owner, "original-owner")
	}
}

func TestConfigCache_GetAll_ReturnsDeepCopyNested(t *testing.T) {
	mock := newMockDDB()
	s := newTestStore(mock)

	seedConfig(mock, types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: "nested-pipe", Owner: "team-x"},
		Job: types.JobConfig{
			Type:   "glue",
			Config: map[string]interface{}{"jobName": "value"},
		},
		SLA: &types.SLAConfig{
			Deadline:         "14:00",
			ExpectedDuration: "30m",
		},
	})

	cache := NewConfigCache(s, 5*time.Minute)

	// First call: retrieve configs.
	configs1, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("first GetAll: %v", err)
	}

	cfg1 := configs1["nested-pipe"]
	if cfg1 == nil {
		t.Fatal("expected nested-pipe config, got nil")
		return
	}

	// Mutate nested map (simulates what InjectDateArgs does).
	cfg1.Job.Config["injected"] = "corrupted"

	// Mutate nested pointer field.
	cfg1.SLA.Deadline = "23:59"

	// Second call: cache must be unaffected.
	configs2, err := cache.GetAll(context.Background())
	if err != nil {
		t.Fatalf("second GetAll: %v", err)
	}

	cfg2 := configs2["nested-pipe"]
	if cfg2 == nil {
		t.Fatal("expected nested-pipe config on second call, got nil")
		return
	}

	// Verify Job.Config map was not corrupted.
	if _, ok := cfg2.Job.Config["injected"]; ok {
		t.Error("Job.Config mutation leaked into cache: 'injected' key should not exist")
	}
	if cfg2.Job.Config["jobName"] != "value" {
		t.Errorf("Job.Config[\"jobName\"] = %v, want %q", cfg2.Job.Config["jobName"], "value")
	}

	// Verify SLA pointer field was not corrupted.
	if cfg2.SLA == nil {
		t.Fatal("SLA should not be nil")
	}
	if cfg2.SLA.Deadline != "14:00" {
		t.Errorf("SLA.Deadline = %q, want %q (cache was mutated)", cfg2.SLA.Deadline, "14:00")
	}
}
