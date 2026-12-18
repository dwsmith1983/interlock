package lambda

import (
	"maps"
	"slices"
	"testing"

	"github.com/aws/aws-lambda-go/events"
	"github.com/stretchr/testify/assert"
)

func TestExtractSensorData(t *testing.T) {
	pk, sk := events.NewStringAttribute("PIPELINE#p"), events.NewStringAttribute("SENSOR#s")
	ready := events.NewStringAttribute("ready")
	tests := []struct {
		name  string
		image map[string]events.DynamoDBAttributeValue
		want  map[string]interface{}
	}{
		{"NilImage", nil, nil},
		{"DataMapUnwrapped", map[string]events.DynamoDBAttributeValue{"PK": pk, "SK": sk,
			"data": events.NewMapAttribute(map[string]events.DynamoDBAttributeValue{"status": ready})}, map[string]interface{}{"status": "ready"}},
		{"FlatFields", map[string]events.DynamoDBAttributeValue{"PK": pk, "SK": sk, "status": ready}, map[string]interface{}{"status": "ready"}},
		{"TTLSkipped", map[string]events.DynamoDBAttributeValue{"PK": pk, "SK": sk,
			"ttl": events.NewNumberAttribute("1709280000"), "status": ready}, map[string]interface{}{"status": "ready"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ExtractSensorData(tt.image))
		})
	}
}

func TestConvertAttributeValue(t *testing.T) {
	tests := []struct {
		name string
		av   events.DynamoDBAttributeValue
		want interface{}
	}{
		{"String", events.NewStringAttribute("ready"), "ready"},
		{"Integer", events.NewNumberAttribute("10"), float64(10)},
		{"Float", events.NewNumberAttribute("1.5"), 1.5},
		{"Bool", events.NewBooleanAttribute(true), true},
		{"Map", events.NewMapAttribute(map[string]events.DynamoDBAttributeValue{"inner": events.NewStringAttribute("value")}),
			map[string]interface{}{"inner": "value"}},
		{"List", events.NewListAttribute([]events.DynamoDBAttributeValue{events.NewStringAttribute("a"), events.NewStringAttribute("b")}),
			[]interface{}{"a", "b"}},
		{"Null", events.NewNullAttribute(), nil},
		{"Binary", events.NewBinaryAttribute([]byte{1}), nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, ConvertAttributeValue(tt.av))
		})
	}
}

func TestSensorKeyMatches(t *testing.T) {
	tests := []struct {
		sensorKey, ruleKey string
		want               bool
	}{
		{"orders", "orders", true},
		{"orders#2026-03-10", "orders", true},
		{"orders#20260310", "orders", true},
		{"orders#2026-03-10T07", "orders", true},
		{"orders-count", "orders", false},
		{"orders2", "orders", false},
		{"ordersX#2026-03-10", "orders", false},
		{"order", "orders", false},
		{"orders", "", false},
		{"", "", true},
		{"orders#eu#2026-03-10", "orders#eu", true},
		{"orders#europe", "orders#eu", false},
	}
	for _, tt := range tests {
		t.Run(tt.sensorKey+"/"+tt.ruleKey, func(t *testing.T) {
			assert.Equal(t, tt.want, SensorKeyMatches(tt.sensorKey, tt.ruleKey))
		})
	}
}

// TestDropOtherRunDateSensors: a sensor counts only for the run its date
// names. Date parts must be equal. Hours are compared only when both the
// sensor and the run carry one. A removed sensor maps to its own date, or to
// missing or invalid when it names none.
func TestDropOtherRunDateSensors(t *testing.T) {
	type sensors = map[string]map[string]interface{}
	tests := []struct {
		name        string
		runDate     string
		in          sensors
		wantKept    []string
		wantRemoved map[string]string
	}{
		{"CompactDateKept", "2026-03-10", sensors{"orders": {"date": "20260310"}}, []string{"orders"}, map[string]string{}},
		{"NoDateRemoved", "2026-03-10", sensors{"orders": {"count": 5.0}}, nil, map[string]string{"orders": "missing"}},
		{"MalformedDateRemoved", "2026-03-10", sensors{"orders": {"date": "2026-13-45"}}, nil, map[string]string{"orders": "invalid"}},
		{"NumberDateRemoved", "2026-03-10", sensors{"orders": {"date": 20260310.0}}, nil, map[string]string{"orders": "invalid"}},
		{"BadHourRemoved", "2026-03-10T07", sensors{"orders": {"date": "2026-03-10", "hour": "24"}}, nil, map[string]string{"orders": "invalid"}},
		{"OtherDateRemoved", "2026-03-10", sensors{"orders": {"date": "2026-03-09"}}, nil, map[string]string{"orders": "2026-03-09"}},
		{"DailyRunSensorWithHourKept", "2026-03-10", sensors{"orders": {"date": "2026-03-10", "hour": "07"}}, []string{"orders"}, map[string]string{}},
		{"HourlyRunDateOnlySensorKept", "2026-03-10T07", sensors{"orders": {"date": "2026-03-10"}}, []string{"orders"}, map[string]string{}},
		{"HourlyRunOtherHourRemoved", "2026-03-10T07", sensors{"orders": {"date": "2026-03-10", "hour": "06"}}, nil, map[string]string{"orders": "2026-03-10T06"}},
		{"PerPeriodKeyOtherDateRemoved", "2026-03-10", sensors{"orders#2026-03-10": {"date": "2026-03-09"}}, nil, map[string]string{"orders#2026-03-10": "2026-03-09"}},
		{"Mixed", "2026-03-10", sensors{"keep": {"date": "2026-03-10"}, "old": {"date": "2026-03-09"}, "none": {}},
			[]string{"keep"}, map[string]string{"old": "2026-03-09", "none": "missing"}},
		{"EmptyMap", "2026-03-10", sensors{}, nil, map[string]string{}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			removed := DropOtherRunDateSensors(tt.in, tt.runDate)
			assert.Equal(t, tt.wantRemoved, removed)
			assert.ElementsMatch(t, tt.wantKept, slices.Collect(maps.Keys(tt.in)))
		})
	}
}

// TestDropOtherRunDateSensors_PerPeriodAlias: a per-period sensor for the run
// date still reaches its rule key through RemapPerPeriodSensors, and one for
// another date does not.
func TestDropOtherRunDateSensors_PerPeriodAlias(t *testing.T) {
	sensors := map[string]map[string]interface{}{
		"orders#20260310T07": {"date": "2026-03-10", "hour": "07", "count": 5.0},
		"orders#20260310T06": {"date": "2026-03-10", "hour": "06", "count": 1.0},
	}
	DropOtherRunDateSensors(sensors, "2026-03-10T07")
	RemapPerPeriodSensors(sensors, "2026-03-10T07")
	assert.Equal(t, 5.0, sensors["orders"]["count"])
	assert.NotContains(t, sensors, "orders#20260310T06")
}
