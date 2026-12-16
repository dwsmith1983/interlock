package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// TestReportInvalidSensor: the first report of a rule key and defect
// publishes one SENSOR_INVALID with no schedule or date and leaves its
// marker; another sensor key under the same rule and defect publishes
// nothing, and another defect publishes again. A failed marker write is
// returned with nothing published. A failed publish deletes the marker and
// returns the error, so the next try reports; when the delete fails too, the
// publish error is still returned.
func TestReportInvalidSensor(t *testing.T) {
	fake, mem := storetest.NewMem()
	eb := &testEventBridge{}
	now := time.Date(2026, 3, 10, 6, 0, 0, 0, time.UTC)
	d := &Deps{Store: storetest.NewStore(fake), EventBridge: eb, EventBusName: "bus",
		NowFunc: func() time.Time { return now }, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()
	missing := DateDefect{DateDefectMissingDate, "the row has no date field"}
	badDate := DateDefect{DateDefectBadDate, `date "x" is not YYYY-MM-DD or YYYYMMDD`}
	badHour := DateDefect{DateDefectBadHour, `hour "24" is not 00 to 23`}
	putErr, publishErr := errors.New("put throttled"), errors.New("throttled")
	put, del := fake.PutItemFn, fake.DeleteItemFn
	marker := func(code string) bool {
		return mem.Get("control", types.PipelinePK("p"), "SENSOR_INVALID#upstream#"+code) != nil
	}

	steps := []struct {
		name, sensorKey     string
		defect              DateDefect
		putFails, delFails  bool
		publishErr, wantErr error
		wantCalls           int
		wantMarker          bool
	}{
		{name: "first", sensorKey: "upstream#a", defect: missing, wantCalls: 1, wantMarker: true},
		{name: "same rule and defect", sensorKey: "upstream#b", defect: missing, wantCalls: 1, wantMarker: true},
		{name: "marker write fails", sensorKey: "upstream", defect: badDate, putFails: true, wantErr: putErr, wantCalls: 1},
		{name: "publish fails", sensorKey: "upstream", defect: badHour, publishErr: publishErr, wantErr: publishErr, wantCalls: 2},
		{name: "after the failure", sensorKey: "upstream", defect: badHour, wantCalls: 3, wantMarker: true},
		{name: "publish and marker delete fail", sensorKey: "upstream", defect: badDate, delFails: true,
			publishErr: publishErr, wantErr: publishErr, wantCalls: 4, wantMarker: true},
	}
	for _, st := range steps {
		eb.err = st.publishErr
		fake.PutItemFn, fake.DeleteItemFn = put, del
		if st.putFails {
			fake.PutItemFn = func(context.Context, *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
				return nil, putErr
			}
		}
		if st.delFails {
			fake.DeleteItemFn = func(context.Context, *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
				return nil, errors.New("delete throttled")
			}
		}
		err := ReportInvalidSensor(ctx, d, "p", "upstream", st.sensorKey, SensorRoleTrigger, st.defect)
		if (err != nil) != (st.wantErr != nil) || (err != nil && !errors.Is(err, st.wantErr)) {
			t.Fatalf("%s: err = %v, want %v", st.name, err, st.wantErr)
		}
		if eb.calls != st.wantCalls || marker(st.defect.Code) != st.wantMarker {
			t.Fatalf("%s: publishes %d, marker %v; want %d and %v", st.name, eb.calls, marker(st.defect.Code), st.wantCalls, st.wantMarker)
		}
	}

	entry := eb.last.Entries[0]
	var evt types.InterlockEvent
	if err := json.Unmarshal([]byte(*entry.Detail), &evt); err != nil {
		t.Fatal(err)
	}
	want := map[string]interface{}{"sensorKey": "upstream", "role": "trigger", "reason": badDate.Reason}
	if *entry.DetailType != string(types.EventSensorInvalid) || evt.PipelineID != "p" || evt.ScheduleID != "" || evt.Date != "" ||
		evt.Message != `trigger sensor upstream of p names no valid run date, nothing started: date "x" is not YYYY-MM-DD or YYYYMMDD` ||
		!reflect.DeepEqual(evt.Detail, want) {
		t.Errorf("event %s %+v, want SENSOR_INVALID for p with no schedule or date and detail %v", *entry.DetailType, evt, want)
	}
}
