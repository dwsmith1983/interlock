package store_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
)

// TestGetSensorsWithPrefix pins the consistent SENSOR# prefix query: every
// key that begins with the prefix (orders2 too, as the store does not check a
// boundary), no other key or pipeline, and every page read.
func TestGetSensorsWithPrefix(t *testing.T) {
	fake, _ := storetest.NewMem()
	s := storetest.NewStore(fake)
	data := func(v string) map[string]interface{} { return map[string]interface{}{"v": v} }
	for _, key := range []string{"order", "orders", "orders#2026-03-10", "orders2", "other"} {
		if err := s.WriteSensor(context.Background(), "p", key, data(key)); err != nil {
			t.Fatalf("write %s: %v", key, err)
		}
	}
	if err := s.WriteSensor(context.Background(), "q", "orders", data("q")); err != nil {
		t.Fatalf("write q: %v", err)
	}
	want := map[string]map[string]interface{}{}
	for _, key := range []string{"orders", "orders#2026-03-10", "orders2"} {
		want[key] = data(key)
	}

	query := fake.QueryFn
	for _, limit := range []int32{100, 1} { // rows per page
		fake.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
			if !aws.ToBool(in.ConsistentRead) {
				t.Error("GetSensorsWithPrefix asked for an eventually consistent read")
			}
			in.Limit = aws.Int32(limit)
			return query(ctx, in)
		}
		got, err := s.GetSensorsWithPrefix(context.Background(), "p", "orders")
		if err != nil {
			t.Fatalf("GetSensorsWithPrefix with page limit %d: %v", limit, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("GetSensorsWithPrefix with page limit %d = %v, want %v", limit, got, want)
		}
	}

	injected := errors.New("service unavailable")
	fake.QueryFn = func(context.Context, *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) { return nil, injected }
	_, err := s.GetSensorsWithPrefix(context.Background(), "p", "orders")
	if !errors.Is(err, injected) || !strings.Contains(err.Error(), `"p"`) {
		t.Errorf("GetSensorsWithPrefix error = %v, want %v wrapped with the pipeline", err, injected)
	}
}
