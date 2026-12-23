package store

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

const (
	problemPrefix = "PROBLEM#"
	stopPrefix    = "STOP_REMINDERS#"
)

// Problem is one open problem: an event of Type for a pipeline's run date that
// has not cleared. FirstSeen, LastSent and StoppedAt are RFC3339 UTC;
// CompletedAt is the trigger row's completion a MANUAL_RERUN_REQUIRED was
// raised for. StoppedAt is when a breaker row stopped its reminders, and Stop
// is that breaker row, nil when there is none. RunKey is the key of the RUN#
// row a bad row problem is open for (OpenBadRunRowProblem), "" for any other.
type Problem struct {
	PipelineID, Schedule, Date, Type, FirstSeen, LastSent, CompletedAt, StoppedAt, RunKey string
	Count                                                                                 int
	Stop                                                                                  *ReminderStop
}

// ReminderStop is a STOP_REMINDERS# breaker row: who wrote it and why, both
// optional.
type ReminderStop struct{ By, Why string }

// problemRow is a PROBLEM# row in the control table. It has no ttl: the row
// stays until its problem clears. Live is types.LiveProblem, which puts the
// row on the live index; the updates below leave it in place.
type problemRow struct {
	PK          string `dynamodbav:"PK"`
	SK          string `dynamodbav:"SK"`
	Schedule    string `dynamodbav:"schedule"`
	FirstSeen   string `dynamodbav:"firstSeen"`
	LastSent    string `dynamodbav:"lastSent"`
	Count       int    `dynamodbav:"count"`
	CompletedAt string `dynamodbav:"completedAt,omitempty"`
	StoppedAt   string `dynamodbav:"stoppedAt,omitempty"`
	RunKey      string `dynamodbav:"runKey,omitempty"`
	Live        string `dynamodbav:"live"`
}

// OpenProblem writes p's row unless one exists, which is kept as it is. A row
// raised for an earlier completion than p.CompletedAt (when set; fixed-width
// RFC3339 UTC, so string order is time order) is replaced, as a new problem. The row's firstSeen and lastSent are the store's clock and its
// count is 1; p's own FirstSeen, LastSent and Count are not used.
func (s *Store) OpenProblem(ctx context.Context, p Problem) error {
	_, err := s.putProblem(ctx, p)
	return err
}

// putProblem is OpenProblem, returning the row it wrote, or nil when one was
// open already.
func (s *Store) putProblem(ctx context.Context, p Problem) (*Problem, error) {
	now := s.now().UTC().Format(time.RFC3339)
	item, err := attributevalue.MarshalMap(problemRow{
		PK: types.PipelinePK(p.PipelineID), SK: types.ProblemSK(p.Date, p.Type), Schedule: p.Schedule,
		FirstSeen: now, LastSent: now, Count: 1, CompletedAt: p.CompletedAt, RunKey: p.RunKey, Live: types.LiveProblem,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal problem %q/%s/%s: %w", p.PipelineID, p.Date, p.Type, err)
	}
	in := &dynamodb.PutItemInput{TableName: &s.ControlTable, Item: item, ConditionExpression: aws.String("attribute_not_exists(PK)")}
	if p.CompletedAt != "" {
		in.ConditionExpression = aws.String("attribute_not_exists(PK) OR completedAt < :c")
		in.ExpressionAttributeValues = map[string]ddbtypes.AttributeValue{":c": &ddbtypes.AttributeValueMemberS{Value: p.CompletedAt}}
	}
	_, err = s.Client.PutItem(ctx, in)
	var ccfe *ddbtypes.ConditionalCheckFailedException
	if errors.As(err, &ccfe) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("open problem %q/%s/%s: %w", p.PipelineID, p.Date, p.Type, err)
	}
	p.FirstSeen, p.LastSent, p.Count = now, now, 1
	return &p, nil
}

// ListOpenProblems returns every PROBLEM# row on the live index, each with the
// STOP_REMINDERS# row of the same pipeline, date and type, if any. The breaker
// rows, written by hand and not on the index, are read with one consistent
// Query per pipeline that has a problem. A breaker row with no problem is
// left out. by and why are read only as strings, so a hand-written row of
// another shape still matches.
func (s *Store) ListOpenProblems(ctx context.Context) ([]Problem, error) {
	var problems []Problem
	err := QueryAll(ctx, s.Client, func(startKey map[string]ddbtypes.AttributeValue) *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName:              &s.ControlTable,
			IndexName:              aws.String(types.LiveIndex),
			KeyConditionExpression: aws.String(types.LiveAttr + " = :live"),
			FilterExpression:       aws.String("begins_with(SK, :problemPrefix)"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":live":          &ddbtypes.AttributeValueMemberS{Value: types.LiveProblem},
				":problemPrefix": &ddbtypes.AttributeValueMemberS{Value: problemPrefix},
			},
			ExclusiveStartKey: startKey,
		}
	}, func(items []map[string]ddbtypes.AttributeValue) error {
		for _, item := range items {
			var row problemRow
			if err := attributevalue.UnmarshalMap(item, &row); err != nil {
				return fmt.Errorf("unmarshal problem row: %w", err)
			}
			date, eventType, _ := strings.Cut(strings.TrimPrefix(row.SK, problemPrefix), "#")
			problems = append(problems, Problem{
				PipelineID: strings.TrimPrefix(row.PK, "PIPELINE#"), Schedule: row.Schedule, Date: date, Type: eventType,
				FirstSeen: row.FirstSeen, LastSent: row.LastSent, CompletedAt: row.CompletedAt, StoppedAt: row.StoppedAt, RunKey: row.RunKey, Count: row.Count,
			})
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("query problems: %w", err)
	}
	stops := map[string]map[string]ReminderStop{} // pipeline, then "<date>#<type>"
	for i, p := range problems {
		if _, read := stops[p.PipelineID]; !read {
			if stops[p.PipelineID], err = s.reminderStops(ctx, p.PipelineID); err != nil {
				return nil, err
			}
		}
		if stop, ok := stops[p.PipelineID][p.Date+"#"+p.Type]; ok {
			problems[i].Stop = &stop
		}
	}
	return problems, nil
}

// reminderStops reads a pipeline's STOP_REMINDERS# rows with a consistent
// Query, keyed by "<date>#<type>".
func (s *Store) reminderStops(ctx context.Context, pipelineID string) (map[string]ReminderStop, error) {
	stops := map[string]ReminderStop{}
	err := QueryAll(ctx, s.Client, func(startKey map[string]ddbtypes.AttributeValue) *dynamodb.QueryInput {
		return &dynamodb.QueryInput{
			TableName:              &s.ControlTable,
			KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :prefix)"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":pk":     &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
				":prefix": &ddbtypes.AttributeValueMemberS{Value: stopPrefix},
			},
			ConsistentRead:    aws.Bool(true),
			ExclusiveStartKey: startKey,
		}
	}, func(items []map[string]ddbtypes.AttributeValue) error {
		for _, item := range items {
			stops[strings.TrimPrefix(attrString(item, "SK"), stopPrefix)] = ReminderStop{By: attrString(item, "by"), Why: attrString(item, "why")}
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("query reminder stops %q: %w", pipelineID, err)
	}
	return stops, nil
}

// attrString is item's string attribute name, or "" when it is absent or not
// a string.
func attrString(item map[string]ddbtypes.AttributeValue, name string) string {
	if v, ok := item[name].(*ddbtypes.AttributeValueMemberS); ok {
		return v.Value
	}
	return ""
}

// DeleteProblem removes p's row while its firstSeen is still p.FirstSeen, and
// reports whether it did. A row opened again since p was read (replaced, or
// deleted and reopened) has another firstSeen and stays. A row replaced within
// the same second as the read is still deleted, since firstSeen has second
// precision.
func (s *Store) DeleteProblem(ctx context.Context, p Problem) (bool, error) {
	_, err := s.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName:                 &s.ControlTable,
		Key:                       problemKey(p),
		ConditionExpression:       aws.String("firstSeen = :f"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":f": &ddbtypes.AttributeValueMemberS{Value: p.FirstSeen}},
	})
	var ccfe *ddbtypes.ConditionalCheckFailedException
	if errors.As(err, &ccfe) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("delete problem %q/%s/%s: %w", p.PipelineID, p.Date, p.Type, err)
	}
	return true, nil
}

// MarkReminderSent records a reminder for p: lastSent becomes at and count
// p.Count + 1, while the row's firstSeen is still p.FirstSeen. It reports
// false for a row opened again since p was read, or gone.
func (s *Store) MarkReminderSent(ctx context.Context, p Problem, at time.Time) (bool, error) {
	_, err := s.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName:                &s.ControlTable,
		Key:                      problemKey(p),
		UpdateExpression:         aws.String("SET lastSent = :t, #count = :n"),
		ConditionExpression:      aws.String("firstSeen = :f"),
		ExpressionAttributeNames: map[string]string{"#count": "count"},
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
			":t": &ddbtypes.AttributeValueMemberS{Value: at.UTC().Format(time.RFC3339)},
			":n": &ddbtypes.AttributeValueMemberN{Value: strconv.Itoa(p.Count + 1)},
			":f": &ddbtypes.AttributeValueMemberS{Value: p.FirstSeen},
		},
	})
	var ccfe *ddbtypes.ConditionalCheckFailedException
	if errors.As(err, &ccfe) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("mark reminder sent %q/%s/%s: %w", p.PipelineID, p.Date, p.Type, err)
	}
	return true, nil
}

// SetProblemStopped sets p's stoppedAt, or removes it when stoppedAt is "",
// while the row's firstSeen is still p.FirstSeen. A row opened again since p
// was read, or gone, is left alone.
func (s *Store) SetProblemStopped(ctx context.Context, p Problem, stoppedAt string) error {
	in := &dynamodb.UpdateItemInput{
		TableName:                 &s.ControlTable,
		Key:                       problemKey(p),
		UpdateExpression:          aws.String("REMOVE stoppedAt"),
		ConditionExpression:       aws.String("firstSeen = :f"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":f": &ddbtypes.AttributeValueMemberS{Value: p.FirstSeen}},
	}
	if stoppedAt != "" {
		in.UpdateExpression = aws.String("SET stoppedAt = :s")
		in.ExpressionAttributeValues[":s"] = &ddbtypes.AttributeValueMemberS{Value: stoppedAt}
	}
	_, err := s.Client.UpdateItem(ctx, in)
	var ccfe *ddbtypes.ConditionalCheckFailedException
	if err != nil && !errors.As(err, &ccfe) {
		return fmt.Errorf("set problem stopped %q/%s/%s: %w", p.PipelineID, p.Date, p.Type, err)
	}
	return nil
}

// DeleteReminderStop removes the breaker row for a pipeline's date and type.
func (s *Store) DeleteReminderStop(ctx context.Context, pipelineID, date, eventType string) error {
	_, err := s.Client.DeleteItem(ctx, &dynamodb.DeleteItemInput{
		TableName: &s.ControlTable,
		Key: map[string]ddbtypes.AttributeValue{
			"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(pipelineID)},
			"SK": &ddbtypes.AttributeValueMemberS{Value: types.StopRemindersSK(date, eventType)},
		},
	})
	if err != nil {
		return fmt.Errorf("delete reminder stop %q/%s/%s: %w", pipelineID, date, eventType, err)
	}
	return nil
}

func problemKey(p Problem) map[string]ddbtypes.AttributeValue {
	return map[string]ddbtypes.AttributeValue{
		"PK": &ddbtypes.AttributeValueMemberS{Value: types.PipelinePK(p.PipelineID)},
		"SK": &ddbtypes.AttributeValueMemberS{Value: types.ProblemSK(p.Date, p.Type)},
	}
}
