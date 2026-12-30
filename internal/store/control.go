package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
	"github.com/dwsmith1983/interlock/pkg/validation"
)

// RejectedConfig is a CONFIG row ListConfigs could not load.
type RejectedConfig struct {
	PK         string // the row's raw partition key
	PipelineID string // empty when PK has no "PIPELINE#<id>" form
	Reason     string
	Hash       string // configHash of the raw config string; empty when there is none
}

// configHash is the first 16 hex characters of the SHA-256 of s: short, but
// enough to tell one version of a config from the next.
func configHash(s string) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:])[:16]
}

// ListConfigs reads all CONFIG rows from the control table's live index,
// where each carries live = CONFIG; a row without it is never read. The
// filter on SK keeps out any other row that sets live = CONFIG. The index is
// eventually consistent, so a row written moments ago can be missing. A row
// that does not load (bad PK, missing or non-string config, JSON that does
// not unmarshal, a config that fails validation) is returned as a rejection,
// so one team's bad config never hides another's. Only a DynamoDB error
// fails the read.
func (s *Store) ListConfigs(ctx context.Context) (map[string]*types.PipelineConfig, []RejectedConfig, error) {
	configs := make(map[string]*types.PipelineConfig)
	var rejected []RejectedConfig

	err := QueryAll(ctx, s.Client, func(startKey map[string]ddbtypes.AttributeValue) *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName:              &s.ControlTable,
			IndexName:              aws.String(types.LiveIndex),
			KeyConditionExpression: aws.String(types.LiveAttr + " = :live"),
			FilterExpression:       aws.String("SK = :sk"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":live": &ddbtypes.AttributeValueMemberS{Value: types.LiveConfig},
				":sk":   &ddbtypes.AttributeValueMemberS{Value: types.ConfigSK},
			},
			ExclusiveStartKey: startKey,
		}
	}, func(items []map[string]ddbtypes.AttributeValue) error {
		for _, item := range items {
			cfg, r := loadConfigRow(item)
			if cfg == nil {
				rejected = append(rejected, r)
				continue
			}
			configs[r.PipelineID] = cfg
		}
		return nil
	})
	if err != nil {
		return nil, nil, fmt.Errorf("query configs: %w", err)
	}
	return configs, rejected, nil
}

// loadConfigRow parses and validates one CONFIG row. It returns the config, or
// nil and the rejection; PK and PipelineID are filled in either way.
func loadConfigRow(item map[string]ddbtypes.AttributeValue) (*types.PipelineConfig, RejectedConfig) {
	var r RejectedConfig
	if pk, ok := item["PK"].(*ddbtypes.AttributeValueMemberS); ok {
		r.PK = pk.Value
	}
	if id, ok := strings.CutPrefix(r.PK, "PIPELINE#"); ok && id != "" {
		r.PipelineID = id
	}
	raw, isString := item["config"].(*ddbtypes.AttributeValueMemberS)
	if isString {
		r.Hash = configHash(raw.Value)
	}
	var cfg types.PipelineConfig
	switch _, present := item["config"]; {
	case r.PipelineID == "":
		r.Reason = fmt.Sprintf("invalid PK %q", r.PK)
	case !present:
		r.Reason = "config attribute missing"
	case !isString:
		r.Reason = "config is not a string"
	default:
		if err := json.Unmarshal([]byte(raw.Value), &cfg); err != nil {
			r.Reason = "unmarshal config: " + err.Error()
		} else if cfg.Pipeline.ID != r.PipelineID {
			// Handlers take the ID from the PK, so the rule on pipeline.id
			// covers the PK only when the two match.
			r.Reason = fmt.Sprintf("PK id %q does not match pipeline.id %q", r.PipelineID, cfg.Pipeline.ID)
		} else if errs := append(validation.ValidatePipelineConfig(&cfg), validation.ExecutionFitErrors(&cfg, executionTimeout())...); len(errs) > 0 {
			r.Reason = strings.Join(errs, "; ")
		} else {
			return &cfg, r
		}
	}
	r.Reason = CutReason(r.Reason)
	return nil, r
}

// executionTimeout is the Step Functions execution timeout from
// SFN_TIMEOUT_SECONDS, or 0 when it is unset, not a number or not positive.
func executionTimeout() time.Duration {
	sec, err := strconv.Atoi(os.Getenv("SFN_TIMEOUT_SECONDS"))
	if err != nil || sec <= 0 {
		return 0
	}
	return time.Duration(sec) * time.Second
}

// maxReasonBytes bounds a rejection reason, which can quote the config.
const maxReasonBytes = 1024

// CutReason cuts a config rejection reason to maxReasonBytes; ToValidUTF8
// drops a rune the cut splits.
func CutReason(reason string) string {
	return strings.ToValidUTF8(reason[:min(len(reason), maxReasonBytes)], "")
}

// configInvalidKey is the key of rejection r's marker: r's own PK and SK
// CONFIG_INVALID#<hash>, the hash of the reason when r has no config string.
func configInvalidKey(r RejectedConfig) map[string]ddbtypes.AttributeValue {
	hash := r.Hash
	if hash == "" {
		hash = configHash(r.Reason)
	}
	return map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: r.PK},
		"SK": &ddbtypes.AttributeValueMemberS{Value: "CONFIG_INVALID#" + hash},
	}
}

// MarkConfigInvalid records that rejection r was reported, one marker per
// broken config version, expiring at now+ttl. It returns false and writes
// nothing while an unexpired marker exists.
func (s *Store) MarkConfigInvalid(ctx context.Context, r RejectedConfig, now time.Time, ttl time.Duration) (bool, error) {
	won, err := s.putReportMarker(ctx, configInvalidKey(r), now, ttl)
	if err != nil {
		return false, fmt.Errorf("mark config invalid for %q: %w", r.PK, err)
	}
	return won, nil
}

// ClearConfigInvalid deletes rejection r's marker, so r is reported again.
func (s *Store) ClearConfigInvalid(ctx context.Context, r RejectedConfig) error {
	if _, err := s.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: &s.ControlTable, Key: configInvalidKey(r)}); err != nil {
		return fmt.Errorf("clear config invalid marker for %q: %w", r.PK, err)
	}
	return nil
}

// sensorInvalidKey is the key of the marker for a defect of the pipeline's
// sensor rows under ruleKey: SK SENSOR_INVALID#<rule key>#<code>, which no
// SENSOR# read or stream route matches.
func sensorInvalidKey(pipelineID, ruleKey, code string) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
		"SK": &ddbtypes.AttributeValueMemberS{Value: "SENSOR_INVALID#" + ruleKey + "#" + code},
	}
}

// MarkSensorInvalid records that a sensor row under ruleKey naming no valid
// run date, for the defect code, was reported, expiring at now+ttl. It
// returns false and writes nothing while an unexpired marker exists.
func (s *Store) MarkSensorInvalid(ctx context.Context, pipelineID, ruleKey, code string, now time.Time, ttl time.Duration) (bool, error) {
	won, err := s.putReportMarker(ctx, sensorInvalidKey(pipelineID, ruleKey, code), now, ttl)
	if err != nil {
		return false, fmt.Errorf("mark sensor %s invalid for %q: %w", ruleKey, pipelineID, err)
	}
	return won, nil
}

// ClearSensorInvalid deletes the marker MarkSensorInvalid wrote, so the
// defect is reported again.
func (s *Store) ClearSensorInvalid(ctx context.Context, pipelineID, ruleKey, code string) error {
	if _, err := s.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: &s.ControlTable, Key: sensorInvalidKey(pipelineID, ruleKey, code)}); err != nil {
		return fmt.Errorf("clear sensor %s invalid marker for %q: %w", ruleKey, pipelineID, err)
	}
	return nil
}

// putReportMarker writes the marker row at key, expiring at now+ttl, unless
// an unexpired one is there; it reports whether it wrote. The condition reads
// the ttl because DynamoDB deletes expired rows only eventually.
func (s *Store) putReportMarker(ctx context.Context, key map[string]ddbtypes.AttributeValue, now time.Time, ttl time.Duration) (bool, error) {
	item := maps.Clone(key)
	item["ttl"] = &ddbtypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", now.Add(ttl).Unix())}
	_, err := s.Client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:                 &s.ControlTable,
		Item:                      item,
		ConditionExpression:       aws.String("attribute_not_exists(PK) OR #ttl < :now"),
		ExpressionAttributeNames:  map[string]string{"#ttl": "ttl"},
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":now": &ddbtypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", now.Unix())}},
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// GetConfig retrieves the pipeline configuration from the control table.
// Returns nil, nil if the item does not exist.
// It does not resolve schedule.exclude.calendars, so Skip is empty: a
// caller that checks exclusions uses GetResolvedConfig or the ConfigCache.
func (s *Store) GetConfig(ctx context.Context, pipelineID string) (*types.PipelineConfig, error) {
	out, err := s.Client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.ConfigSK},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("get config for %q: %w", pipelineID, err)
	}
	if out.Item == nil {
		return nil, nil
	}

	configAttr, ok := out.Item["config"]
	if !ok {
		return nil, fmt.Errorf("config attribute missing for %q", pipelineID)
	}
	configStr, ok := configAttr.(*ddbtypes.AttributeValueMemberS)
	if !ok {
		return nil, fmt.Errorf("config attribute is not a string for %q", pipelineID)
	}

	var cfg types.PipelineConfig
	if err := json.Unmarshal([]byte(configStr.Value), &cfg); err != nil {
		return nil, fmt.Errorf("unmarshal config for %q: %w", pipelineID, err)
	}
	return &cfg, nil
}

// GetSensorData retrieves sensor data for a given pipeline and sensor key.
// Returns nil, nil if the item does not exist.
func (s *Store) GetSensorData(ctx context.Context, pipelineID, sensorKey string) (map[string]interface{}, error) {
	out, err := s.Client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      &s.ControlTable,
		ConsistentRead: aws.Bool(true),
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.SensorSK(sensorKey)},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("get sensor %q for %q: %w", sensorKey, pipelineID, err)
	}
	if out.Item == nil {
		return nil, nil
	}

	var rec types.ControlRecord
	if err := attributevalue.UnmarshalMap(out.Item, &rec); err != nil {
		return nil, fmt.Errorf("unmarshal sensor %q for %q: %w", sensorKey, pipelineID, err)
	}
	return rec.Data, nil
}

// GetAllSensors retrieves all sensor rows for a pipeline.
// Returns a map of sensor key to data. The sensor key is the raw SK suffix
// (e.g. "SENSOR#upstream-complete" -> key "upstream-complete").
func (s *Store) GetAllSensors(ctx context.Context, pipelineID string) (map[string]map[string]interface{}, error) {
	return s.GetSensorsWithPrefix(ctx, pipelineID, "")
}

// GetSensorsWithPrefix is GetAllSensors for the sensor keys that begin with
// keyPrefix, read with the same strongly consistent Query. It checks no
// boundary: "orders" also returns "orders2".
func (s *Store) GetSensorsWithPrefix(ctx context.Context, pipelineID, keyPrefix string) (map[string]map[string]interface{}, error) {
	result := make(map[string]map[string]interface{})

	err := QueryAll(ctx, s.Client, func(startKey map[string]ddbtypes.AttributeValue) *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName:              &s.ControlTable,
			ConsistentRead:         aws.Bool(true),
			KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :prefix)"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":pk":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
				":prefix": &ddbtypes.AttributeValueMemberS{Value: types.SensorSK(keyPrefix)},
			},
			ExclusiveStartKey: startKey,
		}
	}, func(items []map[string]ddbtypes.AttributeValue) error {
		for _, item := range items {
			var rec types.ControlRecord
			if err := attributevalue.UnmarshalMap(item, &rec); err != nil {
				return fmt.Errorf("unmarshal sensor row: %w", err)
			}
			const prefix = "SENSOR#"
			if len(rec.SK) > len(prefix) {
				key := rec.SK[len(prefix):]
				result[key] = rec.Data
			}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("query sensors for %q: %w", pipelineID, err)
	}
	return result, nil
}

// GetSensorsBetween retrieves the pipeline's sensor rows from fromKey through
// toKey, keys that begin with toKey included. The result has the shape of
// GetAllSensors; the read is eventually consistent.
func (s *Store) GetSensorsBetween(ctx context.Context, pipelineID, fromKey, toKey string) (map[string]map[string]interface{}, error) {
	result := make(map[string]map[string]interface{})
	err := QueryAll(ctx, s.Client, func(startKey map[string]ddbtypes.AttributeValue) *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName:              &s.ControlTable,
			KeyConditionExpression: aws.String("PK = :pk AND SK BETWEEN :from AND :to"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":pk":   &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
				":from": &ddbtypes.AttributeValueMemberS{Value: types.SensorSK(fromKey)},
				":to":   &ddbtypes.AttributeValueMemberS{Value: types.SensorSK(toKey) + "~"},
			},
			ExclusiveStartKey: startKey,
		}
	}, func(items []map[string]ddbtypes.AttributeValue) error {
		for _, item := range items {
			var rec types.ControlRecord
			if err := attributevalue.UnmarshalMap(item, &rec); err != nil {
				return fmt.Errorf("unmarshal sensor row: %w", err)
			}
			result[strings.TrimPrefix(rec.SK, types.SensorSK(""))] = rec.Data
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("query sensors %q to %q for %q: %w", fromKey, toKey, pipelineID, err)
	}
	return result, nil
}

// runRow is a RUN# row: an expected run with its times as RFC3339 UTC
// strings, each left out when the run has none, and its ttl.
type runRow struct {
	PK            string `dynamodbav:"PK"`
	SK            string `dynamodbav:"SK"`
	StartBy       string `dynamodbav:"startBy,omitempty"`
	CutoffAt      string `dynamodbav:"cutoffAt,omitempty"`
	SLAWarningAt  string `dynamodbav:"slaWarningAt,omitempty"`
	SLABreachAt   string `dynamodbav:"slaBreachAt,omitempty"`
	ScheduledFrom string `dynamodbav:"scheduledFrom,omitempty"`
	TTL           int64  `dynamodbav:"ttl,omitempty"`
}

// hourlyRunKeyLayout is the time layout of an hourly run key.
const hourlyRunKeyLayout = "2006-01-02T15"

// runKeyTime reads a run key, YYYY-MM-DD or YYYY-MM-DDThh, as a time in UTC.
func runKeyTime(key string) (time.Time, error) {
	layout := "2006-01-02"
	if len(key) == len(hourlyRunKeyLayout) {
		layout = hourlyRunKeyLayout
	}
	t, err := time.Parse(layout, key)
	if err != nil {
		return time.Time{}, fmt.Errorf("run key %q is not YYYY-MM-DD or YYYY-MM-DDThh", key)
	}
	return t, nil
}

// WriteRun writes the pipeline's RUN# row for rec, replacing any row for the
// same run key. Each time is stored in UTC at whole seconds. The ttl is
// retentionTTL after the latest of the stored times and the run key's own
// instant (its date at 00:00 UTC, or its hour in UTC), so a run with no times
// expires too. A run key that is neither YYYY-MM-DD nor YYYY-MM-DDThh is an
// error.
func (s *Store) WriteRun(ctx context.Context, pipelineID string, rec types.RunRecord) error {
	latest, err := runKeyTime(rec.RunKey)
	if err != nil {
		return fmt.Errorf("run row for %q: %w", pipelineID, err)
	}
	format := func(t *time.Time) string {
		if t == nil || t.IsZero() {
			return ""
		}
		u := t.UTC().Truncate(time.Second)
		if u.After(latest) {
			latest = u
		}
		return u.Format(time.RFC3339)
	}
	row := runRow{
		PK: types.PipelinePK(pipelineID), SK: types.RunSK(rec.RunKey), ScheduledFrom: rec.ScheduledFrom,
		StartBy: format(&rec.StartBy), CutoffAt: format(&rec.CutoffAt),
		SLAWarningAt: format(rec.SLAWarningAt), SLABreachAt: format(rec.SLABreachAt),
	}
	row.TTL = latest.Add(retentionTTL).Unix()
	item, err := attributevalue.MarshalMap(row)
	if err != nil {
		return fmt.Errorf("marshal run row %q for %q: %w", rec.RunKey, pipelineID, err)
	}
	if _, err := s.Client.PutItem(ctx, &dynamodb.PutItemInput{TableName: &s.ControlTable, Item: item}); err != nil {
		return fmt.Errorf("write run row %q for %q: %w", rec.RunKey, pipelineID, err)
	}
	return nil
}

// DeleteRun deletes the pipeline's RUN# row for runKey, if there is one.
func (s *Store) DeleteRun(ctx context.Context, pipelineID, runKey string) error {
	_, err := s.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.RunSK(runKey)},
		},
	})
	if err != nil {
		return fmt.Errorf("delete run row %q for %q: %w", runKey, pipelineID, err)
	}
	return nil
}

// GetRun returns the pipeline's RUN# row for runKey, or nil when there is
// none. The read is strongly consistent. A row that does not read is a
// *BadRunRowError, and a failed read is returned.
func (s *Store) GetRun(ctx context.Context, pipelineID, runKey string) (*types.RunRecord, error) {
	out, err := s.Client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.RunSK(runKey)},
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, fmt.Errorf("get run row %s for %q: %w", QuoteValue(runKey), pipelineID, err)
	}
	if out.Item == nil {
		return nil, nil
	}
	rec, err := readRunRow(pipelineID, out.Item)
	if err != nil {
		return nil, err
	}
	return &rec, nil
}

// RunRowBad reports whether the pipeline's RUN# row runKey is there and does
// not read (GetRun). runKey is the key as stored, so a key of any text is read
// back. The read is strongly consistent, and a failed read is returned.
func (s *Store) RunRowBad(ctx context.Context, pipelineID, runKey string) (bool, error) {
	_, err := s.GetRun(ctx, pipelineID, runKey)
	var bad *BadRunRowError
	if errors.As(err, &bad) {
		return true, nil
	}
	return false, err
}

// OpenBadRunRowProblem opens the WATCHDOG_DEGRADED problem for the pipeline's
// RUN# row runKey and returns it, or nil when it is open already. The row key
// may hold any text, so a digest of it, "run-" and 16 hex digits, stands in
// for the problem's date, and the key itself is kept in the runKey attribute.
func (s *Store) OpenBadRunRowProblem(ctx context.Context, pipelineID, runKey string) (*Problem, error) {
	sum := sha256.Sum256([]byte(runKey))
	return s.putProblem(ctx, Problem{PipelineID: pipelineID, Date: "run-" + hex.EncodeToString(sum[:8]),
		Type: string(types.EventWatchdogDegraded), RunKey: runKey})
}

// ListRuns returns the pipeline's expected runs (RUN# rows) from fromDate
// through toDate, hourly keys on toDate included, in SK order. A row written
// without times (by hand) has zero times. Times are returned in UTC. Every row
// that does not read is a *BadRunRowError in the joined error, and the call
// then returns no runs. A failed Query returns its error alone, without the
// bad rows of the pages before it. The read is eventually consistent.
func (s *Store) ListRuns(ctx context.Context, pipelineID, fromDate, toDate string) ([]types.RunRecord, error) {
	return s.listRuns(ctx, pipelineID, fromDate, toDate, false)
}

// ListRunsConsistent is ListRuns with a strongly consistent read, so every row
// written or deleted before the call is returned as last written, or not at all.
func (s *Store) ListRunsConsistent(ctx context.Context, pipelineID, fromDate, toDate string) ([]types.RunRecord, error) {
	return s.listRuns(ctx, pipelineID, fromDate, toDate, true)
}

func (s *Store) listRuns(ctx context.Context, pipelineID, fromDate, toDate string, consistent bool) ([]types.RunRecord, error) {
	var runs []types.RunRecord
	var errs []error
	err := QueryAll(ctx, s.Client, func(startKey map[string]ddbtypes.AttributeValue) *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName:              &s.ControlTable,
			KeyConditionExpression: aws.String("PK = :pk AND SK BETWEEN :from AND :to"),
			ConsistentRead:         aws.Bool(consistent),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":pk":   &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
				":from": &ddbtypes.AttributeValueMemberS{Value: types.RunSK(fromDate)},
				":to":   &ddbtypes.AttributeValueMemberS{Value: types.RunSK(toDate) + "~"},
			},
			ExclusiveStartKey: startKey,
		}
	}, func(items []map[string]ddbtypes.AttributeValue) error {
		for _, item := range items {
			rec, err := readRunRow(pipelineID, item)
			if err != nil {
				errs = append(errs, err)
				continue
			}
			runs = append(runs, rec)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("query runs for %q: %w", pipelineID, err)
	}
	if len(errs) > 0 {
		return nil, errors.Join(errs...)
	}
	return runs, nil
}

// readRunRow reads a RUN# item's key and times. A row that does not read is a
// *BadRunRowError.
func readRunRow(pipelineID string, item map[string]ddbtypes.AttributeValue) (types.RunRecord, error) {
	var row runRow
	if err := attributevalue.UnmarshalMap(item, &row); err != nil {
		return types.RunRecord{}, &BadRunRowError{PipelineID: pipelineID, RunKey: strings.TrimPrefix(attrString(item, "SK"), types.RunSK("")),
			Reason: "an attribute has the wrong type", Err: err}
	}
	return row.record(pipelineID)
}

// record reads the row's key and times. A key that is not YYYY-MM-DD or
// YYYY-MM-DDThh, or a time that is not RFC3339, is a *BadRunRowError.
func (r runRow) record(pipelineID string) (types.RunRecord, error) {
	key := strings.TrimPrefix(r.SK, types.RunSK(""))
	if _, err := runKeyTime(key); err != nil {
		return types.RunRecord{}, &BadRunRowError{PipelineID: pipelineID, RunKey: key, Reason: "the key is not YYYY-MM-DD or YYYY-MM-DDThh"}
	}
	var err error
	parse := func(attr, v string) *time.Time {
		if v == "" || err != nil {
			return nil
		}
		t, perr := time.Parse(time.RFC3339, v)
		if perr != nil { // the parse error quotes the stored value, so it is left out
			err = &BadRunRowError{PipelineID: pipelineID, RunKey: key, Reason: attr + " is not RFC3339"}
			return nil
		}
		t = t.UTC()
		return &t
	}
	rec := types.RunRecord{RunKey: key, ScheduledFrom: r.ScheduledFrom,
		SLAWarningAt: parse("slaWarningAt", r.SLAWarningAt), SLABreachAt: parse("slaBreachAt", r.SLABreachAt)}
	if t := parse("startBy", r.StartBy); t != nil {
		rec.StartBy = *t
	}
	if t := parse("cutoffAt", r.CutoffAt); t != nil {
		rec.CutoffAt = *t
	}
	return rec, err
}

// ListTriggers returns the pipeline's TRIGGER# rows for schedule from
// fromDate through toDate, hourly keys on toDate included, in SK order, as
// stored and unvalidated (a malformed date in the SK is returned as is). The
// read is eventually consistent, so a row written moments ago can be missing
// or show its previous status.
func (s *Store) ListTriggers(ctx context.Context, pipelineID, schedule, fromDate, toDate string) ([]types.ControlRecord, error) {
	return s.listTriggers(ctx, pipelineID, schedule, fromDate, toDate, false)
}

// ListTriggersConsistent is ListTriggers with a strongly consistent read, so
// every row written before the call is returned as last written.
func (s *Store) ListTriggersConsistent(ctx context.Context, pipelineID, schedule, fromDate, toDate string) ([]types.ControlRecord, error) {
	return s.listTriggers(ctx, pipelineID, schedule, fromDate, toDate, true)
}

func (s *Store) listTriggers(ctx context.Context, pipelineID, schedule, fromDate, toDate string, consistent bool) ([]types.ControlRecord, error) {
	var recs []types.ControlRecord
	err := QueryAll(ctx, s.Client, func(startKey map[string]ddbtypes.AttributeValue) *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName:              &s.ControlTable,
			KeyConditionExpression: aws.String("PK = :pk AND SK BETWEEN :from AND :to"),
			ConsistentRead:         aws.Bool(consistent),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":pk":   &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
				":from": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, fromDate)},
				":to":   &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, toDate) + "~"},
			},
			ExclusiveStartKey: startKey,
		}
	}, func(items []map[string]ddbtypes.AttributeValue) error {
		for _, item := range items {
			var rec types.ControlRecord
			if err := attributevalue.UnmarshalMap(item, &rec); err != nil {
				return fmt.Errorf("unmarshal trigger row: %w", err)
			}
			recs = append(recs, rec)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("query triggers %s %q to %q for %q: %w", schedule, fromDate, toDate, pipelineID, err)
	}
	return recs, nil
}

// ownRowTTL is how long Interlock's own control rows (SENSOR# markers and
// baselines, the RERUN_REQUEST# rows it writes) live. The longest reader is
// the post-run baseline, written at completion and read until the watch
// window (at most MaxPostRunWatchWindow) after completedAt; a day of slack
// is added on top. A baseline that a rerun's completion did not rewrite (no
// post-run sensor then, or a failed capture) can expire inside the rerun's
// window; the next post-run write then seeds a new one.
const ownRowTTL = validation.MaxPostRunWatchWindow + 24*time.Hour

// WriteSensor writes (or overwrites) one of Interlock's own SENSOR# rows,
// expiring ownRowTTL after the write. User sensor rows are not written here.
func (s *Store) WriteSensor(ctx context.Context, pipelineID, sensorKey string, data map[string]interface{}) error {
	rec := types.ControlRecord{
		PK:   types.PipelinePK(pipelineID),
		SK:   types.SensorSK(sensorKey),
		Data: data,
		TTL:  s.now().Add(ownRowTTL).Unix(),
	}

	item, err := attributevalue.MarshalMap(rec)
	if err != nil {
		return fmt.Errorf("marshal sensor %q for %q: %w", sensorKey, pipelineID, err)
	}

	_, err = s.Client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: &s.ControlTable,
		Item:      item,
	})
	if err != nil {
		return fmt.Errorf("write sensor %q for %q: %w", sensorKey, pipelineID, err)
	}
	return nil
}

// WriteSensorIfAbsent writes one of Interlock's own SENSOR# rows, expiring
// ownRowTTL after the write, only if it does not already exist. Returns true
// if the write succeeded (key was absent), false if the key already existed.
// This is used for idempotent first-occurrence recording.
func (s *Store) WriteSensorIfAbsent(ctx context.Context, pipelineID, sensorKey string, data map[string]interface{}) (bool, error) {
	rec := types.ControlRecord{
		PK:   types.PipelinePK(pipelineID),
		SK:   types.SensorSK(sensorKey),
		Data: data,
		TTL:  s.now().Add(ownRowTTL).Unix(),
	}

	item, err := attributevalue.MarshalMap(rec)
	if err != nil {
		return false, fmt.Errorf("marshal sensor %q for %q: %w", sensorKey, pipelineID, err)
	}

	_, err = s.Client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           &s.ControlTable,
		Item:                item,
		ConditionExpression: aws.String("attribute_not_exists(PK)"),
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, fmt.Errorf("write sensor if absent %q for %q: %w", sensorKey, pipelineID, err)
	}
	return true, nil
}

// WriteSensorFieldIfAbsent sets field to value inside the data map of an
// existing sensor row, only while the row exists and the field is not there.
// A missing row or a field already present is a false return with no error,
// and nothing is written. The row's data attribute must already be a map: a
// row without one, which WriteSensor writes for a nil map (data is
// omitempty), or one whose data is not a map, returns an error because
// DynamoDB rejects the document path. An empty non-nil map is stored as an
// empty data map and takes the field. The row's ttl is left as it was.
func (s *Store) WriteSensorFieldIfAbsent(ctx context.Context, pipelineID, sensorKey, field string, value map[string]interface{}) (bool, error) {
	av, err := attributevalue.Marshal(value)
	if err != nil {
		return false, fmt.Errorf("marshal field %q of sensor %q for %q: %w", field, sensorKey, pipelineID, err)
	}

	_, err = s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.SensorSK(sensorKey)},
		},
		UpdateExpression:          aws.String("SET #data.#field = :value"),
		ConditionExpression:       aws.String("attribute_exists(PK) AND attribute_not_exists(#data.#field)"),
		ExpressionAttributeNames:  map[string]string{"#data": "data", "#field": field},
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":value": av},
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, fmt.Errorf("write field %q of sensor %q for %q: %w", field, sensorKey, pipelineID, err)
	}
	return true, nil
}

// DeleteSensor removes a sensor row from the control table.
func (s *Store) DeleteSensor(ctx context.Context, pipelineID, sensorKey string) error {
	_, err := s.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.SensorSK(sensorKey)},
		},
	})
	if err != nil {
		return fmt.Errorf("delete sensor %q for %q: %w", sensorKey, pipelineID, err)
	}
	return nil
}

// WriteRerunRequest writes a RERUN_REQUEST row of Interlock's own (late-data,
// data-drift) to the control table, expiring ownRowTTL after the write.
// The stream-router picks this up via DynamoDB streams and validates
// via the circuit breaker before starting a new SFN execution.
func (s *Store) WriteRerunRequest(ctx context.Context, pipelineID, schedule, date, reason string) error {
	now := s.now()
	_, err := s.Client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: &s.ControlTable,
		Item: map[string]ddbtypes.AttributeValue{
			"PK":          &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK":          &ddbtypes.AttributeValueMemberS{Value: types.RerunRequestSK(schedule, date)},
			"reason":      &ddbtypes.AttributeValueMemberS{Value: reason},
			"requestedAt": &ddbtypes.AttributeValueMemberS{Value: now.UTC().Format(time.RFC3339)},
			"ttl":         &ddbtypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", now.Add(ownRowTTL).Unix())},
		},
	})
	if err != nil {
		return fmt.Errorf("write rerun request for %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return nil
}

// WriteDryRunMarker writes a DRY_RUN# marker row with a 7-day TTL.
// The write is conditional (attribute_not_exists) so repeated calls are
// idempotent — the original triggeredAt is preserved.
func (s *Store) WriteDryRunMarker(ctx context.Context, pipelineID, schedule, date string, triggeredAt time.Time) (bool, error) {
	ttlEpoch := s.now().Add(7 * 24 * time.Hour).Unix()
	_, err := s.Client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: &s.ControlTable,
		Item: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.DryRunSK(schedule, date)},
			"data": &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{
				"triggeredAt": &ddbtypes.AttributeValueMemberS{Value: triggeredAt.UTC().Format(time.RFC3339)},
			}},
			"ttl": &ddbtypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", ttlEpoch)},
		},
		ConditionExpression: aws.String("attribute_not_exists(PK)"),
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, fmt.Errorf("write dry-run marker %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return true, nil
}

// GetDryRunMarker reads the DRY_RUN# marker for a given pipeline/schedule/date.
// Returns nil, nil if no marker exists.
func (s *Store) GetDryRunMarker(ctx context.Context, pipelineID, schedule, date string) (*types.ControlRecord, error) {
	out, err := s.Client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName:      &s.ControlTable,
		ConsistentRead: aws.Bool(true),
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.DryRunSK(schedule, date)},
		},
	})
	if err != nil {
		return nil, fmt.Errorf("get dry-run marker %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	if out.Item == nil {
		return nil, nil
	}

	var rec types.ControlRecord
	if err := attributevalue.UnmarshalMap(out.Item, &rec); err != nil {
		return nil, fmt.Errorf("unmarshal dry-run marker %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return &rec, nil
}

// AcquireTriggerLock attempts to acquire a trigger lock for a given pipeline,
// schedule, and date. Returns true if the lock was acquired, false if it is
// already held. The row carries no ttl, so DynamoDB never deletes it; its
// staleAt (now plus staleAfter) tells the watchdog when the run is dead.
func (s *Store) AcquireTriggerLock(ctx context.Context, pipelineID, schedule, date string, staleAfter time.Duration) (bool, error) {
	item := newTriggerItem(pipelineID, schedule, date, types.TriggerStatusRunning)
	item["staleAt"] = &ddbtypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", s.now().Add(staleAfter).Unix())}
	_, err := s.Client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           &s.ControlTable,
		Item:                item,
		ConditionExpression: aws.String("attribute_not_exists(PK)"),
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, fmt.Errorf("acquire trigger lock %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return true, nil
}

// ReleaseTriggerLock removes the trigger lock row for a given pipeline, schedule, and date.
func (s *Store) ReleaseTriggerLock(ctx context.Context, pipelineID, schedule, date string) error {
	_, err := s.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
	})
	if err != nil {
		return fmt.Errorf("release trigger lock %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return nil
}

// ListRunningTriggers returns the RUNNING TRIGGER# rows: those on the live
// index with live = RUNNING. The status filter keeps out a row left on the
// index with another status, at the cost of reading it. The index is
// eventually consistent, so a row can be returned RUNNING after it finished;
// read the row itself before acting on it.
func (s *Store) ListRunningTriggers(ctx context.Context) ([]types.ControlRecord, error) {
	var records []types.ControlRecord

	err := QueryAll(ctx, s.Client, func(startKey map[string]ddbtypes.AttributeValue) *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName:                &s.ControlTable,
			IndexName:                aws.String(types.LiveIndex),
			KeyConditionExpression:   aws.String(types.LiveAttr + " = :live"),
			FilterExpression:         aws.String("#status = :running"),
			ExpressionAttributeNames: map[string]string{"#status": "status"},
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":live":    &ddbtypes.AttributeValueMemberS{Value: types.LiveRunning},
				":running": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
			},
			ExclusiveStartKey: startKey,
		}
	}, func(items []map[string]ddbtypes.AttributeValue) error {
		for _, item := range items {
			var rec types.ControlRecord
			if err := attributevalue.UnmarshalMap(item, &rec); err != nil {
				return fmt.Errorf("unmarshal trigger row: %w", err)
			}
			records = append(records, rec)
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("query running triggers: %w", err)
	}
	return records, nil
}

// GetTrigger reads a TRIGGER# row for a specific pipeline/schedule/date.
// Returns nil, nil if the item does not exist.
func (s *Store) GetTrigger(ctx context.Context, pipelineID, schedule, date string) (*types.ControlRecord, error) {
	out, err := s.Client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return nil, fmt.Errorf("get trigger %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	if out.Item == nil {
		return nil, nil
	}

	var rec types.ControlRecord
	if err := attributevalue.UnmarshalMap(out.Item, &rec); err != nil {
		return nil, fmt.Errorf("unmarshal trigger %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return &rec, nil
}

// HasTriggerForDate returns true if any TRIGGER# row exists for the given
// pipeline, schedule, and date prefix. This handles both daily triggers
// (date="2026-03-04") and per-hour triggers (date="2026-03-04T00", etc.)
// by matching the SK prefix "TRIGGER#<schedule>#<datePrefix>".
func (s *Store) HasTriggerForDate(ctx context.Context, pipelineID, schedule, datePrefix string) (bool, error) {
	skPrefix := "TRIGGER#" + schedule + "#" + datePrefix
	out, err := s.Client.Query(ctx, &dynamodb.QueryInput{
		TableName:              &s.ControlTable,
		KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :skPrefix)"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
			":pk":       &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			":skPrefix": &ddbtypes.AttributeValueMemberS{Value: skPrefix},
		},
		Limit:  aws.Int32(1),
		Select: ddbtypes.SelectCount,
	})
	if err != nil {
		return false, fmt.Errorf("query triggers for %q/%s/%s: %w", pipelineID, schedule, datePrefix, err)
	}
	return out.Count > 0, nil
}

// ResetTriggerLock takes a finished date's trigger row back for a rerun: it
// sets the row RUNNING with a fresh staleAt (now plus staleAfter) and removes
// any ttl. It returns (true, nil) when it did, and (false, nil) when the row
// is missing or already RUNNING, so a rerun never starts beside a run in
// progress.
func (s *Store) ResetTriggerLock(ctx context.Context, pipelineID, schedule, date string, staleAfter time.Duration) (bool, error) {
	values := map[string]ddbtypes.AttributeValue{
		":running": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
		":staleAt": &ddbtypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", s.now().Add(staleAfter).Unix())},
	}
	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		ConditionExpression: aws.String("attribute_exists(PK) AND #status <> :running"),
		UpdateExpression:    aws.String(statusUpdate(types.TriggerStatusRunning, []string{"staleAt = :staleAt"}, []string{"#ttl"}, values)),
		ExpressionAttributeNames: map[string]string{
			"#status": "status",
			"#ttl":    "ttl",
		},
		ExpressionAttributeValues: values,
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, fmt.Errorf("reset trigger lock %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return true, nil
}

// RefreshRunningTriggerLock gives a RUNNING trigger row a fresh staleAt (now
// plus staleAfter) and removes any ttl. Unlike ResetTriggerLock it never
// changes the status: it returns (false, nil) when the row is missing or
// already COMPLETED or FAILED_FINAL.
func (s *Store) RefreshRunningTriggerLock(ctx context.Context, pipelineID, schedule, date string, staleAfter time.Duration) (bool, error) {
	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		ConditionExpression:      aws.String("attribute_exists(PK) AND #status = :running"),
		UpdateExpression:         aws.String("SET staleAt = :staleAt REMOVE #ttl"),
		ExpressionAttributeNames: map[string]string{"#status": "status", "#ttl": "ttl"},
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
			":running": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
			":staleAt": &ddbtypes.AttributeValueMemberN{Value: fmt.Sprintf("%d", s.now().Add(staleAfter).Unix())},
		},
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, fmt.Errorf("refresh trigger lock %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return true, nil
}

// ErrTriggerNotFound means MarkTriggerStarted found no trigger row to mark.
var ErrTriggerNotFound = errors.New("trigger row not found")

// ErrLaunchInterrupted means MarkTriggerStarted found the trigger row already
// marked as launching by the same run: an earlier attempt did not finish its
// launch, so the job may be running.
var ErrLaunchInterrupted = errors.New("an earlier attempt of this run did not finish its launch")

// MarkTriggerStarted sets the trigger row's startedAt to at (RFC3339 UTC; a later start
// overwrites it). A positive overdueAfter is set too, in seconds. 0 keeps the
// value an earlier start set. A non-empty launching (the run ID) is also set as the row's
// launching mark, unless the row already holds that value, which wraps
// ErrLaunchInterrupted and changes nothing. It never creates the row: without
// one it wraps ErrTriggerNotFound.
func (s *Store) MarkTriggerStarted(ctx context.Context, pipelineID, schedule, date string, at time.Time, launching string, overdueAfter time.Duration) error {
	in := &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		ConditionExpression: aws.String("attribute_exists(PK)"),
		UpdateExpression:    aws.String("SET startedAt = :t"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
			":t": &ddbtypes.AttributeValueMemberS{Value: at.UTC().Format(time.RFC3339)},
		},
	}
	if launching != "" {
		in.ConditionExpression = aws.String("attribute_exists(PK) AND attribute_not_exists(launching) OR attribute_exists(PK) AND launching <> :run")
		in.UpdateExpression = aws.String("SET startedAt = :t, launching = :run")
		in.ExpressionAttributeValues[":run"] = &ddbtypes.AttributeValueMemberS{Value: launching}
		in.ReturnValuesOnConditionCheckFailure = ddbtypes.ReturnValuesOnConditionCheckFailureAllOld
	}
	if secs := int64(overdueAfter / time.Second); secs > 0 {
		in.UpdateExpression = aws.String(*in.UpdateExpression + ", overdueAfter = :overdue")
		in.ExpressionAttributeValues[":overdue"] = &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(secs, 10)}
	}
	_, err := s.Client.UpdateItem(ctx, in)
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			err = ErrTriggerNotFound
			if len(ccfe.Item) > 0 {
				err = ErrLaunchInterrupted
			}
		}
		return fmt.Errorf("mark trigger started %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return nil
}

// ClearLaunching removes the trigger row's launching mark when it still names
// runID, so the next attempt of the run may launch again. A row without that
// mark is left as it is.
func (s *Store) ClearLaunching(ctx context.Context, pipelineID, schedule, date, runID string) error {
	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		ConditionExpression: aws.String("launching = :run"),
		UpdateExpression:    aws.String("REMOVE launching"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
			":run": &ddbtypes.AttributeValueMemberS{Value: runID},
		},
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return nil
		}
		return fmt.Errorf("clear launching mark %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return nil
}

// MarkTriggerCompleted sets the trigger row to COMPLETED with completedAt = at
// (RFC3339 UTC; a later completion overwrites it) and firstCompletedAt = at
// unless the row already has one, and removes its staleAt and any ttl, taking
// the row off the live index. Like SetTriggerStatus it creates the row when
// absent.
func (s *Store) MarkTriggerCompleted(ctx context.Context, pipelineID, schedule, date string, at time.Time) error {
	values := map[string]ddbtypes.AttributeValue{":t": &ddbtypes.AttributeValueMemberS{Value: at.UTC().Format(time.RFC3339)}}
	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		UpdateExpression:          aws.String(statusUpdate(types.TriggerStatusCompleted, []string{"completedAt = :t", "firstCompletedAt = if_not_exists(firstCompletedAt, :t)"}, []string{"#ttl", "staleAt"}, values)),
		ExpressionAttributeNames:  map[string]string{"#status": "status", "#ttl": "ttl"},
		ExpressionAttributeValues: values,
	})
	if err != nil {
		return fmt.Errorf("mark trigger completed %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return nil
}

// RecordSLAVerdict sets slaVerdict on the date's trigger row to verdict,
// unless the row already has one or is missing: a failed condition returns
// nil, so the first verdict stays and no row is ever created.
func (s *Store) RecordSLAVerdict(ctx context.Context, pipelineID, schedule, date, verdict string) error {
	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		ConditionExpression: aws.String("attribute_exists(PK) AND attribute_not_exists(slaVerdict)"),
		UpdateExpression:    aws.String("SET slaVerdict = :v"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
			":v": &ddbtypes.AttributeValueMemberS{Value: verdict},
		},
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return nil
		}
		return fmt.Errorf("record SLA verdict %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return nil
}

// FailTriggerUnlessCompleted sets the trigger row to FAILED_FINAL (removing
// its staleAt, any ttl and live, creating it when absent) unless it is
// COMPLETED. It returns false, and writes nothing, for a COMPLETED row.
func (s *Store) FailTriggerUnlessCompleted(ctx context.Context, pipelineID, schedule, date string) (bool, error) {
	values := map[string]ddbtypes.AttributeValue{":completed": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusCompleted}}
	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		ConditionExpression:       aws.String("attribute_not_exists(PK) OR #status <> :completed"),
		UpdateExpression:          aws.String(statusUpdate(types.TriggerStatusFailedFinal, nil, []string{"#ttl", "staleAt"}, values)),
		ExpressionAttributeNames:  map[string]string{"#status": "status", "#ttl": "ttl"},
		ExpressionAttributeValues: values,
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, fmt.Errorf("fail trigger %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return true, nil
}

// FailStaleTrigger closes a dead run: it sets the trigger row to FAILED_FINAL,
// removing its staleAt, any ttl and live, only while the row is RUNNING with
// staleAt seen. It returns false, and writes nothing, when the row is gone,
// has another status or another staleAt (a retry refreshed it).
func (s *Store) FailStaleTrigger(ctx context.Context, pipelineID, schedule, date string, seen int64) (bool, error) {
	values := map[string]ddbtypes.AttributeValue{
		":running": &ddbtypes.AttributeValueMemberS{Value: types.TriggerStatusRunning},
		":seen":    &ddbtypes.AttributeValueMemberN{Value: strconv.FormatInt(seen, 10)},
	}
	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		ConditionExpression:       aws.String("#status = :running AND staleAt = :seen"),
		UpdateExpression:          aws.String(statusUpdate(types.TriggerStatusFailedFinal, nil, []string{"#ttl", "staleAt"}, values)),
		ExpressionAttributeNames:  map[string]string{"#status": "status", "#ttl": "ttl"},
		ExpressionAttributeValues: values,
	})
	if err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) {
			return false, nil
		}
		return false, fmt.Errorf("fail stale trigger %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return true, nil
}

// SetTriggerStatus updates the status attribute of a trigger row, creating it
// when absent, and its live attribute to match (statusUpdate). COMPLETED and
// FAILED_FINAL also remove its staleAt and any ttl; any other status leaves
// every other attribute as it was.
func (s *Store) SetTriggerStatus(ctx context.Context, pipelineID, schedule, date, status string) error {
	names := map[string]string{
		"#status": "status",
	}
	values := map[string]ddbtypes.AttributeValue{}

	// A finished run is no longer stale. Removing a ttl left by an older
	// writer keeps DynamoDB from deleting the row, after which the watchdog
	// reconcile loop would start the date again.
	var remove []string
	if status == types.TriggerStatusCompleted || status == types.TriggerStatusFailedFinal {
		remove = []string{"#ttl", "staleAt"}
		names["#ttl"] = "ttl"
	}

	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		},
		UpdateExpression:          aws.String(statusUpdate(status, nil, remove, values)),
		ExpressionAttributeNames:  names,
		ExpressionAttributeValues: values,
	})
	if err != nil {
		return fmt.Errorf("set trigger status %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return nil
}

// CreateTriggerIfAbsent writes a trigger row with the given status only if no
// trigger row exists for this pipeline/schedule/date. Returns true if the row
// was created, false if a row already existed (TOCTOU-safe via conditional put).
func (s *Store) CreateTriggerIfAbsent(ctx context.Context, pipelineID, schedule, date, status string) (bool, error) {
	_, err := s.Client.PutItem(ctx, &dynamodb.PutItemInput{
		TableName:           &s.ControlTable,
		Item:                newTriggerItem(pipelineID, schedule, date, status),
		ConditionExpression: aws.String("attribute_not_exists(PK)"),
	})
	if err != nil {
		var condErr *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &condErr) {
			return false, nil
		}
		return false, fmt.Errorf("create trigger if absent %q/%s/%s: %w", pipelineID, schedule, date, err)
	}
	return true, nil
}

// newTriggerItem is a new trigger row with status, on the live index when
// the status is RUNNING.
func newTriggerItem(pipelineID, schedule, date, status string) map[string]ddbtypes.AttributeValue {
	item := map[string]ddbtypes.AttributeValue{
		"PK":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
		"SK":     &ddbtypes.AttributeValueMemberS{Value: types.TriggerSK(schedule, date)},
		"status": &ddbtypes.AttributeValueMemberS{Value: status},
	}
	if status == types.TriggerStatusRunning {
		item[types.LiveAttr] = &ddbtypes.AttributeValueMemberS{Value: types.LiveRunning}
	}
	return item
}

// statusUpdate is the UpdateExpression that sets a trigger row's status
// (#status) to status, with set and remove as the writer's other clauses.
// It decides the row's live attribute from the status: RUNNING sets
// live = RUNNING, putting the row on the live index where the watchdog finds
// running rows; any other status removes live. It adds :s, and :live for
// RUNNING, to values.
func statusUpdate(status string, set, remove []string, values map[string]ddbtypes.AttributeValue) string {
	values[":s"] = &ddbtypes.AttributeValueMemberS{Value: status}
	set = append([]string{"#status = :s"}, set...)
	if status == types.TriggerStatusRunning {
		values[":live"] = &ddbtypes.AttributeValueMemberS{Value: types.LiveRunning}
		set = append(set, types.LiveAttr+" = :live")
	} else {
		remove = append(slices.Clone(remove), types.LiveAttr)
	}
	expr := "SET " + strings.Join(set, ", ")
	if len(remove) > 0 {
		expr += " REMOVE " + strings.Join(remove, ", ")
	}
	return expr
}
