package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// ErrMappingUnreadable marks a mapping row that was read but does not decode,
// as opposed to a failed read.
var ErrMappingUnreadable = errors.New("mapping row unreadable")

// GetMapping reads the mapping row. An absent row is an empty mapping; a row
// without a string mapping attribute, or one that does not decode, is an
// error wrapping ErrMappingUnreadable.
func (s *Store) GetMapping(ctx context.Context) (*types.Mapping, error) {
	out, err := s.Client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.MappingPK},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.MappingSK},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("get mapping: %w", err)
	}
	if out.Item == nil {
		return &types.Mapping{}, nil
	}
	raw, ok := out.Item["mapping"].(*ddbtypes.AttributeValueMemberS)
	if !ok {
		return nil, fmt.Errorf("%w: no string mapping attribute", ErrMappingUnreadable)
	}
	var m types.Mapping
	if err := json.Unmarshal([]byte(raw.Value), &m); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrMappingUnreadable, err)
	}
	return &m, nil
}

// GetResolvedConfig is GetConfig with schedule.exclude.calendars resolved
// into schedule.exclude.skip from the current mapping row, which it reads
// only for a config that names a calendar. A calendar the row lacks, or a
// row that does not decode, is an error.
func (s *Store) GetResolvedConfig(ctx context.Context, pipelineID string) (*types.PipelineConfig, error) {
	cfg, err := s.GetConfig(ctx, pipelineID)
	if err != nil || cfg == nil || cfg.Schedule.Exclude == nil || len(cfg.Schedule.Exclude.Calendars) == 0 {
		return cfg, err
	}
	m, err := s.GetMapping(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolve calendars for %q: %w", pipelineID, err)
	}
	skip, reason := calendarRanges(cfg.Schedule.Exclude.Calendars, m, "")
	if reason != "" {
		return nil, fmt.Errorf("resolve calendars for %q: %s", pipelineID, reason)
	}
	cfg.Schedule.Exclude.Skip = skip
	return cfg, nil
}

// MappingCache caches the mapping row with a TTL. The mapping it returns is
// shared: callers must not modify it.
type MappingCache struct {
	store    *Store
	mu       sync.Mutex
	mapping  *types.Mapping
	loadedAt time.Time
	ttl      time.Duration
}

// NewMappingCache creates a mapping cache with the given TTL.
func NewMappingCache(s *Store, ttl time.Duration) *MappingCache {
	return &MappingCache{store: s, ttl: ttl}
}

// Get returns the mapping, reading the row when the cached copy is older
// than the TTL. A failed read is returned and not cached.
func (c *MappingCache) Get(ctx context.Context) (*types.Mapping, error) { return c.load(ctx, false) }

// Invalidate makes the next Get read the row.
func (c *MappingCache) Invalidate() {
	c.mu.Lock()
	c.loadedAt = time.Time{}
	c.mu.Unlock()
}

// load returns the cached mapping while it is within the TTL, else reads the
// row; force reads it regardless, for a config refresh that must see the
// current row.
func (c *MappingCache) load(ctx context.Context, force bool) (*types.Mapping, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !force && c.store.now().Sub(c.loadedAt) < c.ttl {
		return c.mapping, nil
	}
	m, err := c.store.GetMapping(ctx)
	if err != nil {
		return nil, err
	}
	c.mapping, c.loadedAt = m, c.store.now()
	return m, nil
}
