package store

import (
	"context"
	"errors"
	"testing"
	"time"

	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dwsmith1983/interlock/pkg/types"
)

const shutdownMapping = `{"calendars":{"company-shutdown":[{"from":"2026-12-24","to":"2027-01-02"}]}}`

func seedMapping(mock *mockDDB, mapping string) {
	mock.putRaw("control", map[string]ddbtypes.AttributeValue{
		"PK":      &ddbtypes.AttributeValueMemberS{Value: types.MappingPK},
		"SK":      &ddbtypes.AttributeValueMemberS{Value: types.MappingSK},
		"mapping": &ddbtypes.AttributeValueMemberS{Value: mapping},
	})
}

func seedMappingNoAttr(mock *mockDDB) {
	mock.putRaw("control", map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.MappingPK},
		"SK": &ddbtypes.AttributeValueMemberS{Value: types.MappingSK},
	})
}

// countGetItems makes mock count its GetItem calls.
func countGetItems(mock *mockDDB) *int {
	n := 0
	mock.errFn = func(op string) error {
		if op == "GetItem" {
			n++
		}
		return nil
	}
	return &n
}

func calendarConfig(id string, calendars ...string) types.PipelineConfig {
	return types.PipelineConfig{
		Pipeline: types.PipelineIdentity{ID: id},
		Schedule: types.ScheduleConfig{Exclude: &types.ExclusionConfig{Calendars: calendars}},
	}
}

// newCalendarCaches returns a config cache over mock with a mapping cache.
func newCalendarCaches(mock *mockDDB, mappingTTL time.Duration) (*ConfigCache, *MappingCache) {
	s := newTestStore(mock)
	cache := NewConfigCache(s, 5*time.Minute)
	cache.Mapping = NewMappingCache(s, mappingTTL)
	return cache, cache.Mapping
}

func TestGetMapping(t *testing.T) {
	readErr := errors.New("throttled")
	tests := []struct {
		name    string
		seed    func(*mockDDB)
		wantErr error // nil: an empty mapping and no error
	}{
		{name: "absent row is empty", seed: func(*mockDDB) {}},
		{name: "malformed JSON", seed: func(m *mockDDB) { seedMapping(m, `{"calendars":`) }, wantErr: ErrMappingUnreadable},
		{name: "no mapping attribute", seed: seedMappingNoAttr, wantErr: ErrMappingUnreadable},
		{name: "read error", seed: func(m *mockDDB) { m.errFn = errOnOp("GetItem", readErr) }, wantErr: readErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := newMockDDB()
			tt.seed(mock)
			m, err := newTestStore(mock).GetMapping(context.Background())
			if tt.wantErr == nil {
				require.NoError(t, err)
				assert.Equal(t, &types.Mapping{}, m)
				return
			}
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, errors.Is(tt.wantErr, ErrMappingUnreadable), errors.Is(err, ErrMappingUnreadable),
				"only a row that does not decode is unreadable")
		})
	}
}

func TestMappingCache_TTLAndInvalidate(t *testing.T) {
	const ttl = 5 * time.Minute
	mock := newMockDDB()
	seedMapping(mock, shutdownMapping)
	gets := countGetItems(mock)
	s := newTestStore(mock)
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	s.Now = func() time.Time { return now }
	cache := NewMappingCache(s, ttl)
	ctx := context.Background()

	steps := []struct {
		name       string
		advance    time.Duration
		invalidate bool
		wantReads  int
	}{
		{name: "first Get reads", wantReads: 1},
		{name: "inside the ttl is cached", advance: ttl - time.Second, wantReads: 1},
		{name: "past the ttl reads again", advance: 2 * time.Second, wantReads: 2},
		{name: "Invalidate reads again", invalidate: true, wantReads: 3},
	}
	for _, st := range steps {
		now = now.Add(st.advance)
		if st.invalidate {
			cache.Invalidate()
		}
		m, err := cache.Get(ctx)
		require.NoError(t, err, st.name)
		assert.Len(t, m.Calendars["company-shutdown"], 1, st.name)
		assert.Equal(t, st.wantReads, *gets, st.name)
	}
}

func TestMappingCache_ReadErrorIsNotCached(t *testing.T) {
	mock := newMockDDB()
	seedMapping(mock, `not json`)
	cache := NewMappingCache(newTestStore(mock), 5*time.Minute)
	_, err := cache.Get(context.Background())
	require.Error(t, err)
	seedMapping(mock, shutdownMapping)
	m, err := cache.Get(context.Background())
	require.NoError(t, err)
	assert.Len(t, m.Calendars, 1)
}

// Every case seeds follower (company-shutdown), broken (company-shutdown,
// nope) and plain (weekends, no calendars); plain always loads.
func TestConfigCache_ResolvesCalendars(t *testing.T) {
	const unknownShutdown = `schedule.exclude.calendars names unknown calendar "company-shutdown"`
	readErr := errors.New("mapping read throttled")
	tests := []struct {
		name         string
		seed         func(*mockDDB)
		noMapping    bool              // ConfigCache.Mapping left nil
		wantRejected map[string]string // pipeline ID to reason
		wantErr      error
	}{
		{name: "resolves", seed: func(m *mockDDB) { seedMapping(m, shutdownMapping) },
			wantRejected: map[string]string{"broken": `schedule.exclude.calendars names unknown calendar "nope"`}},
		{name: "nil mapping cache is empty", seed: func(m *mockDDB) { seedMapping(m, shutdownMapping) }, noMapping: true,
			wantRejected: map[string]string{"follower": unknownShutdown, "broken": unknownShutdown}},
		{name: "malformed JSON", seed: func(m *mockDDB) { seedMapping(m, `{"calendars":`) }, wantRejected: map[string]string{
			"follower": "mapping row unreadable: unexpected end of JSON input", "broken": "mapping row unreadable: unexpected end of JSON input"}},
		{name: "no mapping attribute", seed: seedMappingNoAttr, wantRejected: map[string]string{
			"follower": "mapping row unreadable: no string mapping attribute", "broken": "mapping row unreadable: no string mapping attribute"}},
		{name: "read error fails the refresh", seed: func(m *mockDDB) { m.errFn = errOnOp("GetItem", readErr) }, wantErr: readErr},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := newMockDDB()
			seedConfig(mock, calendarConfig("follower", "company-shutdown"))
			seedConfig(mock, calendarConfig("broken", "company-shutdown", "nope"))
			seedConfig(mock, types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "plain"}, Schedule: types.ScheduleConfig{Exclude: &types.ExclusionConfig{Weekends: true}}})
			tt.seed(mock)
			cache, _ := newCalendarCaches(mock, 5*time.Minute)
			if tt.noMapping {
				cache.Mapping = nil
			}

			configs, err := cache.GetAll(context.Background())
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Contains(t, configs, "plain")
			if _, rejected := tt.wantRejected["follower"]; !rejected {
				require.Contains(t, configs, "follower")
				assert.Equal(t, []types.DateRange{{From: "2026-12-24", To: "2027-01-02"}}, configs["follower"].Schedule.Exclude.Skip)
			}
			rejected, err := cache.Rejected(context.Background())
			require.NoError(t, err)
			got := map[string]string{}
			for _, r := range rejected {
				assert.Equal(t, types.PipelinePK(r.PipelineID), r.PK)
				assert.NotContains(t, configs, r.PipelineID)
				got[r.PipelineID] = r.Reason
			}
			assert.Equal(t, tt.wantRejected, got)
		})
	}
}

// One refresh is one snapshot: it reads the mapping row even while the
// mapping cache is fresh, and invalidating the config cache invalidates the
// mapping cache too.
func TestConfigCache_RefreshReloadsMapping(t *testing.T) {
	mock := newMockDDB()
	seedMapping(mock, `{}`)
	seedConfig(mock, calendarConfig("follower", "company-shutdown"))
	cache, mappings := newCalendarCaches(mock, time.Hour)
	ctx := context.Background()

	_, err := mappings.Get(ctx)
	require.NoError(t, err)
	seedMapping(mock, shutdownMapping)
	configs, err := cache.GetAll(ctx)
	require.NoError(t, err)
	assert.Contains(t, configs, "follower", "refresh must read the current mapping row")
	gets := countGetItems(mock)
	cache.Invalidate()
	_, err = mappings.Get(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, *gets, "mapping reads after ConfigCache.Invalidate")
}

// GetResolvedConfig reads the mapping row only for a config that names a
// calendar, and fails when a calendar does not resolve.
func TestGetResolvedConfig(t *testing.T) {
	shutdown := []types.DateRange{{From: "2026-12-24", To: "2027-01-02"}}
	tests := []struct {
		name      string
		cfg       *types.PipelineConfig // nil: no CONFIG row
		mapping   string
		wantSkip  []types.DateRange
		wantErr   string
		wantReads int
	}{
		{name: "resolves", cfg: new(calendarConfig("p", "company-shutdown")), mapping: shutdownMapping, wantSkip: shutdown, wantReads: 2},
		{name: "no calendars reads no mapping", cfg: &types.PipelineConfig{Pipeline: types.PipelineIdentity{ID: "p"}}, mapping: shutdownMapping, wantReads: 1},
		{name: "no config", mapping: shutdownMapping, wantReads: 1},
		{name: "unknown calendar", cfg: new(calendarConfig("p", "nope")), mapping: shutdownMapping, wantErr: `unknown calendar "nope"`, wantReads: 2},
		{name: "unreadable mapping", cfg: new(calendarConfig("p", "company-shutdown")), mapping: `{`, wantErr: "mapping row unreadable", wantReads: 2},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mock := newMockDDB()
			seedMapping(mock, tt.mapping)
			if tt.cfg != nil {
				seedConfig(mock, *tt.cfg)
			}
			gets := countGetItems(mock)

			cfg, err := newTestStore(mock).GetResolvedConfig(context.Background(), "p")

			assert.Equal(t, tt.wantReads, *gets, "GetItem calls")
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, cfg)
				return
			}
			require.NoError(t, err)
			if tt.cfg == nil {
				assert.Nil(t, cfg)
				return
			}
			require.NotNil(t, cfg)
			if cfg.Schedule.Exclude != nil {
				assert.Equal(t, tt.wantSkip, cfg.Schedule.Exclude.Skip)
			}
		})
	}
}
