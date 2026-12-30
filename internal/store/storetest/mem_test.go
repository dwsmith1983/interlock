package storetest_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/internal/store/storetest"
	"github.com/dwsmith1983/interlock/pkg/types"
)

func s(v string) *ddbtypes.AttributeValueMemberS { return &ddbtypes.AttributeValueMemberS{Value: v} }

// TestMem_TriggerLockThroughStore drives the conditional writes the trigger
// lock relies on through the real store methods.
func TestMem_TriggerLockThroughStore(t *testing.T) {
	fake, mem := storetest.NewMem()
	st := storetest.NewStore(fake)
	st.Now = func() time.Time { return time.Unix(1000, 0) }
	ctx := context.Background()
	// status is the row's status and whether it has staleAt; a row with ttl
	// fails the test, since trigger rows never carry one.
	status := func() (string, bool) {
		item := mem.Get("control", types.PipelinePK("p"), types.TriggerSK("s", "d"))
		if item == nil {
			return "", false
		}
		if _, hasTTL := item["ttl"]; hasTTL {
			t.Fatalf("trigger row has ttl: %v", item)
		}
		_, hasStaleAt := item["staleAt"]
		return item["status"].(*ddbtypes.AttributeValueMemberS).Value, hasStaleAt
	}

	if ok, err := st.ResetTriggerLock(ctx, "p", "s", "d", time.Hour); ok || err != nil {
		t.Fatalf("reset of an absent row = %v, %v, want false, nil", ok, err)
	}
	for i, want := range []bool{true, false} {
		if ok, err := st.AcquireTriggerLock(ctx, "p", "s", "d", time.Hour); ok != want || err != nil {
			t.Fatalf("acquire %d = %v, %v, want %v, nil", i+1, ok, err, want)
		}
	}
	if ok, err := st.ResetTriggerLock(ctx, "p", "s", "d", time.Hour); ok || err != nil {
		t.Fatalf("reset of a RUNNING row = %v, %v, want false, nil", ok, err)
	}
	// A row left by an older writer still has a ttl; FAILED_FINAL removes it.
	old := mem.Get("control", types.PipelinePK("p"), types.TriggerSK("s", "d"))
	old["ttl"] = &ddbtypes.AttributeValueMemberN{Value: "1"}
	mem.Put("control", old)
	if err := st.SetTriggerStatus(ctx, "p", "s", "d", types.TriggerStatusFailedFinal); err != nil {
		t.Fatal(err)
	}
	if got, hasStaleAt := status(); got != types.TriggerStatusFailedFinal || hasStaleAt {
		t.Fatalf("after SetTriggerStatus = %q staleAt %v, want FAILED_FINAL without staleAt", got, hasStaleAt)
	}
	if ok, err := st.ResetTriggerLock(ctx, "p", "s", "d", time.Hour); !ok || err != nil {
		t.Fatalf("reset of a present row = %v, %v, want true, nil", ok, err)
	}
	if got, hasStaleAt := status(); got != types.TriggerStatusRunning || !hasStaleAt {
		t.Fatalf("after reset = %q staleAt %v, want RUNNING with staleAt", got, hasStaleAt)
	}
	if err := st.ReleaseTriggerLock(ctx, "p", "s", "d"); err != nil {
		t.Fatal(err)
	}
	if got, _ := status(); got != "" {
		t.Fatalf("after release = %q, want no row", got)
	}
}

func TestMem_QueryOrderLimitPagingAndCount(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, sk := range []string{"JOB#s#d#3", "JOB#s#d#1", "JOB#s#d#2", "JOB#s#e#9", "OTHER#1"} {
		mem.Put("joblog", map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s(sk)})
	}
	mem.Put("joblog", map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#q"), "SK": s("JOB#s#d#5")})
	query := func(forward bool, limit int32, start map[string]ddbtypes.AttributeValue, sel ddbtypes.Select) *dynamodb.QueryOutput {
		in := &dynamodb.QueryInput{
			TableName:              aws.String("joblog"),
			KeyConditionExpression: aws.String("PK = :pk AND begins_with(SK, :prefix)"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{
				":pk": s("PIPELINE#p"), ":prefix": s("JOB#s#d#"),
			},
			ScanIndexForward: aws.Bool(forward), ExclusiveStartKey: start, Select: sel,
		}
		if limit > 0 {
			in.Limit = aws.Int32(limit)
		}
		out, err := fake.Query(context.Background(), in)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	sks := func(out *dynamodb.QueryOutput) string {
		var got []string
		for _, it := range out.Items {
			got = append(got, it["SK"].(*ddbtypes.AttributeValueMemberS).Value)
		}
		return strings.Join(got, ",")
	}

	first := query(false, 2, nil, "")
	if sks(first) != "JOB#s#d#3,JOB#s#d#2" || first.LastEvaluatedKey == nil {
		t.Fatalf("newest two = %s (last key %v), want 3,2 and a last key", sks(first), first.LastEvaluatedKey)
	}
	if rest := query(false, 2, first.LastEvaluatedKey, ""); sks(rest) != "JOB#s#d#1" || rest.LastEvaluatedKey != nil {
		t.Fatalf("next page = %s (last key %v), want 1 and no last key", sks(rest), rest.LastEvaluatedKey)
	}
	if fwd := query(true, 0, nil, ""); sks(fwd) != "JOB#s#d#1,JOB#s#d#2,JOB#s#d#3" {
		t.Fatalf("forward = %s", sks(fwd))
	}
	if c := query(true, 0, nil, ddbtypes.SelectCount); c.Count != 3 || c.Items != nil {
		t.Fatalf("count = %d items %v, want 3 and no items", c.Count, c.Items)
	}
}

func TestMem_QueryBetween(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, sk := range []string{"RUN#a", "RUN#b", "RUN#b5", "RUN#c", "SENSOR#b"} {
		mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s(sk)})
	}
	out, err := fake.Query(context.Background(), &dynamodb.QueryInput{
		TableName:                 aws.String("control"),
		KeyConditionExpression:    aws.String("PK = :pk AND SK BETWEEN :from AND :to"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":pk": s("PIPELINE#p"), ":from": s("RUN#b"), ":to": s("RUN#b~")},
	})
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, it := range out.Items {
		got = append(got, it["SK"].(*ddbtypes.AttributeValueMemberS).Value)
	}
	if strings.Join(got, ",") != "RUN#b,RUN#b5" {
		t.Fatalf("between = %v, want RUN#b,RUN#b5", got)
	}
}

func TestMem_ScanAndDelete(t *testing.T) {
	fake, mem := storetest.NewMem()
	mem.Put("control", storetest.ConfigRow("PIPELINE#p", `{"pipeline":{"id":"p"},"job":{"type":"glue","config":{"jobName":"etl"}},"schedule":{"cron":"0 6 * * *","trigger":{"key":"upstream","check":"exists","cutoff":"23:59","cutoffDayOffset":7}}}`))
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s("TRIGGER#s#d")})
	configs, _, err := storetest.NewStore(fake).ListConfigs(context.Background())
	if err != nil || len(configs) != 1 || configs["p"] == nil {
		t.Fatalf("ListConfigs = %v, %v, want only p", configs, err)
	}
	if _, err := fake.DeleteItem(context.Background(), &dynamodb.DeleteItemInput{
		TableName: aws.String("control"), Key: map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s("TRIGGER#s#d")},
	}); err != nil {
		t.Fatal(err)
	}
	if got := mem.Items("control"); len(got) != 1 {
		t.Fatalf("items after delete = %v, want the config row only", got)
	}
}

// TestMem_UpdateIfNotExists: "a = if_not_exists(a, :v)" sets a when the
// item lacks it and keeps the stored value when it has it, beside a plain
// assignment in the same SET.
func TestMem_UpdateIfNotExists(t *testing.T) {
	fake, mem := storetest.NewMem()
	ctx := context.Background()
	key := map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s("X")}
	update := func(v string) {
		t.Helper()
		_, err := fake.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: aws.String("control"), Key: key,
			UpdateExpression:          aws.String("SET last = :v, #first = if_not_exists(#first, :v)"),
			ExpressionAttributeNames:  map[string]string{"#first": "first"},
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": s(v)}})
		if err != nil {
			t.Fatalf("UpdateItem %s: %v", v, err)
		}
	}
	got := func() (string, string) {
		item := mem.Get("control", "PIPELINE#p", "X")
		return item["last"].(*ddbtypes.AttributeValueMemberS).Value, item["first"].(*ddbtypes.AttributeValueMemberS).Value
	}

	update("one")
	if last, first := got(); last != "one" || first != "one" {
		t.Errorf("after the first update last/first = %q %q, want one one", last, first)
	}
	update("two")
	if last, first := got(); last != "two" || first != "one" {
		t.Errorf("after the second update last/first = %q %q, want two one", last, first)
	}
}

// TestMem_UnsupportedExpressionsFail: an expression the fake cannot evaluate
// must fail the call and name the expression, never match silently.
func TestMem_UnsupportedExpressionsFail(t *testing.T) {
	fake, _ := storetest.NewMem()
	ctx := context.Background()
	item := map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s("X")}
	tbl := aws.String("control")
	calls := map[string]func() error{
		"attribute_exists(SK)": func() error {
			_, err := fake.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: item, ConditionExpression: aws.String("attribute_exists(SK)")})
			return err
		},
		"ADD #n :one": func() error {
			_, err := fake.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: tbl, Key: item, UpdateExpression: aws.String("ADD #n :one")})
			return err
		},
		"attribute_exists(PK)": func() error {
			_, err := fake.DeleteItem(ctx, &dynamodb.DeleteItemInput{TableName: tbl, Key: item, ConditionExpression: aws.String("attribute_exists(PK)")})
			return err
		},
		"SET a.b.c = :v": func() error {
			withMap := map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s("M"), "a": &ddbtypes.AttributeValueMemberM{Value: map[string]ddbtypes.AttributeValue{}}}
			if _, err := fake.PutItem(ctx, &dynamodb.PutItemInput{TableName: tbl, Item: withMap}); err != nil {
				t.Fatal(err)
			}
			_, err := fake.UpdateItem(ctx, &dynamodb.UpdateItemInput{TableName: tbl, Key: withMap, UpdateExpression: aws.String("SET a.b.c = :v"),
				ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":v": s("x")}})
			return err
		},
		"reason IN (:s0)": func() error {
			_, err := fake.Query(ctx, &dynamodb.QueryInput{TableName: tbl, KeyConditionExpression: aws.String("PK = :pk"), FilterExpression: aws.String("reason IN (:s0)")})
			return err
		},
		"PK = :pk AND SK > :sk": func() error {
			_, err := fake.Query(ctx, &dynamodb.QueryInput{TableName: tbl, KeyConditionExpression: aws.String("PK = :pk AND SK > :sk")})
			return err
		},
		"#status = :running": func() error {
			_, err := fake.Scan(ctx, &dynamodb.ScanInput{TableName: tbl, FilterExpression: aws.String("#status = :running")})
			return err
		},
	}
	for expr, call := range calls {
		if err := call(); err == nil || !strings.Contains(err.Error(), expr) {
			t.Errorf("%s: err = %v, want an error naming it", expr, err)
		}
	}
}

// TestMem_Conditions: AND binds within an OR group; "=" and "<>" compare a
// named attribute; a missing row satisfies neither. attribute_not_exists
// holds for an attribute the row lacks, by name or #alias, and for any
// attribute of a missing row. A failed condition is a conditional check
// failure, and nothing is written.
func TestMem_Conditions(t *testing.T) {
	const running, notCompleted = "attribute_exists(PK) AND #status = :running", "attribute_not_exists(PK) OR #status <> :completed"
	const noVerdict, noAlias, runningOrNone = "attribute_exists(PK) AND attribute_not_exists(slaVerdict)",
		"attribute_not_exists(#verdict)", "#status = :running OR attribute_not_exists(slaVerdict)"
	const met = "SLA_MET"
	completed := types.TriggerStatusCompleted
	for _, tc := range []struct {
		expr, status string // status "" means no row
		verdict      string // the row's slaVerdict, "" for none
		want         bool
	}{
		{running, types.TriggerStatusRunning, "", true}, {running, completed, "", false}, {running, "", "", false},
		{notCompleted, "", "", true}, {notCompleted, types.TriggerStatusRunning, "", true},
		{notCompleted, types.TriggerStatusFailedFinal, "", true}, {notCompleted, completed, "", false},
		{noVerdict, completed, "", true}, {noVerdict, completed, met, false}, {noVerdict, "", "", false},
		{noAlias, completed, "", true}, {noAlias, completed, met, false}, {noAlias, "", "", true},
		{runningOrNone, completed, "", true}, {runningOrNone, completed, met, false},
		{runningOrNone, types.TriggerStatusRunning, met, true},
	} {
		fake, mem := storetest.NewMem()
		key := map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s("TRIGGER#s#d")}
		if tc.status != "" {
			row := map[string]ddbtypes.AttributeValue{"PK": key["PK"], "SK": key["SK"], "status": s(tc.status)}
			if tc.verdict != "" {
				row["slaVerdict"] = s(tc.verdict)
			}
			mem.Put("control", row)
		}
		_, err := fake.UpdateItem(context.Background(), &dynamodb.UpdateItemInput{
			TableName: aws.String("control"), Key: key, ConditionExpression: aws.String(tc.expr),
			UpdateExpression:         aws.String("SET #ttl = :ttl"),
			ExpressionAttributeNames: map[string]string{"#status": "status", "#ttl": "ttl", "#verdict": "slaVerdict"},
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":running": s(types.TriggerStatusRunning),
				":completed": s(types.TriggerStatusCompleted), ":ttl": &ddbtypes.AttributeValueMemberN{Value: "9"}},
		})
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if got := err == nil; got != tc.want || (err != nil && !errors.As(err, &ccfe)) {
			t.Errorf("%s on %q %q: err = %v, want applied %v (else a conditional check failure)", tc.expr, tc.status, tc.verdict, err, tc.want)
		}
		if _, hasTTL := mem.Get("control", "PIPELINE#p", "TRIGGER#s#d")["ttl"]; hasTTL != tc.want {
			t.Errorf("%s on %q %q: ttl written = %v, want %v", tc.expr, tc.status, tc.verdict, hasTTL, tc.want)
		}
	}
}

// TestMem_ConditionNumberLess: "<" compares number attributes; an absent row
// or attribute satisfies it never, so "attribute_not_exists(PK) OR #ttl < :now"
// writes over an expired row only.
func TestMem_ConditionNumberLess(t *testing.T) {
	n := func(v string) *ddbtypes.AttributeValueMemberN { return &ddbtypes.AttributeValueMemberN{Value: v} }
	for _, tc := range []struct {
		ttl, now string // ttl "" means no row
		want     bool
	}{{"", "100", true}, {"100", "99", false}, {"100", "100", false}, {"100", "101", true}} {
		fake, mem := storetest.NewMem()
		item := map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#p"), "SK": s("M")}
		if tc.ttl != "" {
			mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": item["PK"], "SK": item["SK"], "ttl": n(tc.ttl)})
		}
		_, err := fake.PutItem(context.Background(), &dynamodb.PutItemInput{
			TableName: aws.String("control"), Item: item,
			ConditionExpression:       aws.String("attribute_not_exists(PK) OR #ttl < :now"),
			ExpressionAttributeNames:  map[string]string{"#ttl": "ttl"},
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":now": n(tc.now)},
		})
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if got := err == nil; got != tc.want || (err != nil && !errors.As(err, &ccfe)) {
			t.Errorf("ttl %q now %s: err = %v, want written %v (else a conditional check failure)", tc.ttl, tc.now, err, tc.want)
		}
	}
}

// TestMem_QueryLiveIndex: a Query on the live index matches the live
// attribute, needs IndexName and a string value, rejects ConsistentRead and
// a filter on the index key, applies the filter after Limit (ScannedCount
// counts before it) and pages with a LastEvaluatedKey holding PK, SK and
// live. A table Query takes no filter.
func TestMem_QueryLiveIndex(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, pk := range []string{"PIPELINE#a", "PIPELINE#b", "PIPELINE#c"} {
		mem.Put("control", storetest.ConfigRow(pk, "{}"))
	}
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#b"), "SK": s("SENSOR#x"), "live": s(types.LiveConfig)})
	mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#d"), "SK": s(types.ConfigSK)}) // no live
	ctx := context.Background()
	in := func() *dynamodb.QueryInput {
		return &dynamodb.QueryInput{TableName: aws.String("control"), IndexName: aws.String(types.LiveIndex),
			KeyConditionExpression: aws.String("live = :live"), FilterExpression: aws.String("SK = :sk"),
			ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":live": s(types.LiveConfig), ":sk": s(types.ConfigSK)}}
	}
	pks := func(out *dynamodb.QueryOutput) string {
		var got []string
		for _, it := range out.Items {
			got = append(got, it["PK"].(*ddbtypes.AttributeValueMemberS).Value)
		}
		return strings.Join(got, ",")
	}

	query := func(q *dynamodb.QueryInput) *dynamodb.QueryOutput {
		out, err := fake.Query(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		return out
	}

	all := query(in())
	if pks(all) != "PIPELINE#a,PIPELINE#b,PIPELINE#c" || all.Count != 3 || all.ScannedCount != 4 {
		t.Fatalf("index query = %s count %d scanned %d; want a,b,c, 3 and 4", pks(all), all.Count, all.ScannedCount)
	}

	paged := in()
	paged.Limit = aws.Int32(2)
	first := query(paged)
	if pks(first) != "PIPELINE#a,PIPELINE#b" || first.ScannedCount != 2 {
		t.Fatalf("first page = %s scanned %d; want a,b and 2", pks(first), first.ScannedCount)
	}
	if k := first.LastEvaluatedKey; len(k) != 3 || k["PK"] == nil || k["SK"] == nil || k["live"] == nil {
		t.Fatalf("LastEvaluatedKey = %v, want PK, SK and live", k)
	}
	paged.ExclusiveStartKey = first.LastEvaluatedKey
	second := query(paged)
	if pks(second) != "PIPELINE#c" || second.ScannedCount != 2 || second.LastEvaluatedKey != nil {
		t.Fatalf("second page = %s scanned %d last %v; want c (SENSOR#x filtered out), 2 and no last key",
			pks(second), second.ScannedCount, second.LastEvaluatedKey)
	}

	noIndex := in()
	noIndex.IndexName = nil
	if _, err := fake.Query(ctx, noIndex); err == nil {
		t.Error("live key condition without IndexName succeeded, want an error")
	}
	consistent := in()
	consistent.ConsistentRead = aws.Bool(true)
	if _, err := fake.Query(ctx, consistent); err == nil || !strings.Contains(err.Error(), "ValidationException") {
		t.Errorf("ConsistentRead on the index: err = %v, want a ValidationException", err)
	}
	for name, value := range map[string]ddbtypes.AttributeValue{"missing": nil, "number": &ddbtypes.AttributeValueMemberN{Value: "1"}} {
		badValue := in()
		badValue.ExpressionAttributeValues = map[string]ddbtypes.AttributeValue{":sk": s(types.ConfigSK)}
		if value != nil {
			badValue.ExpressionAttributeValues[":live"] = value
		}
		if _, err := fake.Query(ctx, badValue); err == nil || !strings.Contains(err.Error(), "ValidationException") {
			t.Errorf("%s :live value: err = %v, want a ValidationException", name, err)
		}
	}
	for filter, names := range map[string]map[string]string{"live = :live": nil, "#l = :live": {"#l": "live"}} {
		onKey := in()
		onKey.FilterExpression, onKey.ExpressionAttributeNames = aws.String(filter), names
		onKey.ExpressionAttributeValues = map[string]ddbtypes.AttributeValue{":live": s(types.LiveConfig)}
		if _, err := fake.Query(ctx, onKey); err == nil || !strings.Contains(err.Error(), "ValidationException") {
			t.Errorf("filter %q on the index key: err = %v, want a ValidationException", filter, err)
		}
	}
	table := &dynamodb.QueryInput{TableName: aws.String("control"), KeyConditionExpression: aws.String("PK = :pk"), FilterExpression: aws.String("SK = :sk"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":pk": s("PIPELINE#a"), ":sk": s(types.ConfigSK)}}
	if _, err := fake.Query(ctx, table); err == nil || !strings.Contains(err.Error(), "unsupported FilterExpression") {
		t.Errorf("filter on a table Query: err = %v, want unsupported", err)
	}
}

// TestMem_QueryLiveIndexStatusFilter: the running-trigger Query's
// "#status = :running" filter keeps only the indexed rows with that status.
func TestMem_QueryLiveIndexStatusFilter(t *testing.T) {
	fake, mem := storetest.NewMem()
	for sk, status := range map[string]string{"TRIGGER#s#1": types.TriggerStatusRunning, "TRIGGER#s#2": types.TriggerStatusCompleted} {
		mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#a"), "SK": s(sk), "status": s(status), "live": s(types.LiveRunning)})
	}
	out, err := fake.Query(context.Background(), &dynamodb.QueryInput{TableName: aws.String("control"), IndexName: aws.String(types.LiveIndex),
		KeyConditionExpression: aws.String("live = :live"), FilterExpression: aws.String("#status = :running"),
		ExpressionAttributeNames:  map[string]string{"#status": "status"},
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":live": s(types.LiveRunning), ":running": s(types.TriggerStatusRunning)}})
	if err != nil || out.Count != 1 || out.ScannedCount != 2 || out.Items[0]["SK"].(*ddbtypes.AttributeValueMemberS).Value != "TRIGGER#s#1" {
		t.Fatalf("Query = %+v, %v; want TRIGGER#s#1 only, 2 scanned", out, err)
	}
}

// TestMem_QueryLiveIndexPrefixFilter: a "begins_with(SK, :p)" filter keeps
// only the indexed rows whose SK starts with the prefix.
func TestMem_QueryLiveIndexPrefixFilter(t *testing.T) {
	fake, mem := storetest.NewMem()
	for _, sk := range []string{"PROBLEM#1#X", "SENSOR#x"} {
		mem.Put("control", map[string]ddbtypes.AttributeValue{"PK": s("PIPELINE#a"), "SK": s(sk), "live": s(types.LiveProblem)})
	}
	out, err := fake.Query(context.Background(), &dynamodb.QueryInput{TableName: aws.String("control"), IndexName: aws.String(types.LiveIndex),
		KeyConditionExpression: aws.String("live = :live"), FilterExpression: aws.String("begins_with(SK, :p)"),
		ExpressionAttributeValues: map[string]ddbtypes.AttributeValue{":live": s(types.LiveProblem), ":p": s("PROBLEM#")}})
	if err != nil || out.Count != 1 || out.ScannedCount != 2 || out.Items[0]["SK"].(*ddbtypes.AttributeValueMemberS).Value != "PROBLEM#1#X" {
		t.Fatalf("Query = %+v, %v; want PROBLEM#1#X only, 2 scanned", out, err)
	}
}
