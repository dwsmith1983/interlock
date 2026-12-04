package storetest_test

import (
	"context"
	"maps"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
)

// TestCountReads: a Scan reads its whole table before the filter, a Query the
// items its key condition matches (up to Limit), a GetItem one item, present
// or not; writes and failed reads (an unsupported filter or key condition)
// are not counted.
func TestCountReads(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, sk := range []string{"CONFIG", "SENSOR#a", "SENSOR#b", "TRIGGER#x"} {
		mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": s("P"), "SK": s(sk)})
	}
	mem.Put("joblog", map[string]ddbtypes.AttributeValue{"PK": s("P"), "SK": s("JOB#1")})
	reads := storetest.CountReads(fake, mem)
	ctx := context.Background()

	_, _ = fake.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("control"), FilterExpression: aws.String("SK = :sk"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":sk": s("CONFIG")}})
	_, _ = fake.Scan(ctx, &dynamodb.ScanInput{TableName: aws.String("control"), FilterExpression: aws.String("bad filter")})
	sensors := &dynamodb.QueryInput{TableName: aws.String("control"), KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :p)"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":pk": s("P"), ":p": s("SENSOR#")}}
	_, _ = fake.Query(ctx, sensors)
	sensors.Limit, sensors.Select = aws.Int32(1), ddbtypes.SelectCount
	_, _ = fake.Query(ctx, sensors)
	_, _ = fake.Query(ctx, &dynamodb.QueryInput{TableName: aws.String("control"), KeyConditionExpression: aws.String("SK = :sk")})
	_, _ = fake.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("joblog"), Key: map[string]ddbtypes.AttributeValue{"PK": s("P"), "SK": s("JOB#1")}})
	_, _ = fake.GetItem(ctx, &dynamodb.GetItemInput{TableName: aws.String("joblog"), Key: map[string]ddbtypes.AttributeValue{"PK": s("P"), "SK": s("none")}})
	_, _ = fake.PutItem(ctx, &dynamodb.PutItemInput{TableName: aws.String("control"), Item: map[string]ddbtypes.AttributeValue{"PK": s("P"), "SK": s("new")}})

	want := map[storetest.ReadKey]storetest.Tally{
		{Op: "Scan", Table: "control"}:   {Calls: 1, Items: 4},
		{Op: "Query", Table: "control"}:  {Calls: 2, Items: 3},
		{Op: "GetItem", Table: "joblog"}: {Calls: 2, Items: 2},
	}
	if got := reads.Tallies(); !maps.Equal(got, want) {
		t.Errorf("Tallies() = %v, want %v", got, want)
	}
}
