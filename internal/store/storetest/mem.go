package storetest

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// Mem is an in-memory set of DynamoDB tables keyed by PK and SK. It
// implements the subset of the API the store uses. An expression it does not
// support is an error naming the expression, never a silent match.
type Mem struct {
	mu     sync.Mutex
	tables map[string]map[string]map[string]ddbtypes.AttributeValue // table -> PK+"\x00"+SK -> item
}

// NewMem returns a FakeDynamo whose GetItem, PutItem, UpdateItem, DeleteItem,
// Query and Scan hooks are served by the returned Mem.
func NewMem() (*FakeDynamo, *Mem) {
	m := &Mem{tables: map[string]map[string]map[string]ddbtypes.AttributeValue{}}
	return &FakeDynamo{
		GetItemFn: m.getItem, PutItemFn: m.putItem, UpdateItemFn: m.updateItem,
		DeleteItemFn: m.deleteItem, QueryFn: m.query, ScanFn: m.scan,
	}, m
}

// Put stores item in table unconditionally.
func (m *Mem) Put(table string, item map[string]ddbtypes.AttributeValue) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.table(table)[key(item)] = clone(item)
}

// Get returns a copy of the item, or nil when there is none.
func (m *Mem) Get(table, pk, sk string) map[string]ddbtypes.AttributeValue {
	m.mu.Lock()
	defer m.mu.Unlock()
	return clone(m.table(table)[pk+"\x00"+sk])
}

// Items returns copies of every item in table, sorted by PK then SK.
func (m *Mem) Items(table string) []map[string]ddbtypes.AttributeValue {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sorted(table, func(map[string]ddbtypes.AttributeValue) bool { return true })
}

// ConfigRow builds the CONFIG row under pk carrying live = CONFIG. An empty
// config leaves the config attribute out.
func ConfigRow(pk, config string) map[string]ddbtypes.AttributeValue {
	item := map[string]ddbtypes.AttributeValue{
		"PK":           &ddbtypes.AttributeValueMemberS{Value: pk},
		"SK":           &ddbtypes.AttributeValueMemberS{Value: types.ConfigSK},
		types.LiveAttr: &ddbtypes.AttributeValueMemberS{Value: types.LiveConfig},
	}
	if config != "" {
		item["config"] = &ddbtypes.AttributeValueMemberS{Value: config}
	}
	return item
}

// LiveValue is the :live value an index Query reads (types.LiveConfig for the
// config load, types.LiveRunning for the running triggers), or "" for a table
// Query.
func LiveValue(in *dynamodb.QueryInput) string {
	if v, ok := in.ExpressionAttributeValues[":live"].(*ddbtypes.AttributeValueMemberS); ok && in.IndexName != nil {
		return v.Value
	}
	return ""
}

func (m *Mem) table(name string) map[string]map[string]ddbtypes.AttributeValue {
	t, ok := m.tables[name]
	if !ok {
		t = map[string]map[string]ddbtypes.AttributeValue{}
		m.tables[name] = t
	}
	return t
}

func (m *Mem) sorted(table string, keep func(map[string]ddbtypes.AttributeValue) bool) []map[string]ddbtypes.AttributeValue {
	keys := make([]string, 0, len(m.tables[table]))
	for k, item := range m.tables[table] {
		if keep(item) {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	out := make([]map[string]ddbtypes.AttributeValue, len(keys))
	for i, k := range keys {
		out[i] = clone(m.tables[table][k])
	}
	return out
}

func str(v ddbtypes.AttributeValue) string {
	if s, ok := v.(*ddbtypes.AttributeValueMemberS); ok {
		return s.Value
	}
	return ""
}

// num is a number attribute's value, or "" for anything else.
func num(v ddbtypes.AttributeValue) string {
	if n, ok := v.(*ddbtypes.AttributeValueMemberN); ok {
		return n.Value
	}
	return ""
}

// scalar is an attribute's type and value, so "=" tells N 1 from S "1".
func scalar(v ddbtypes.AttributeValue) string { return fmt.Sprintf("%T%s%s", v, str(v), num(v)) }

func key(item map[string]ddbtypes.AttributeValue) string {
	return str(item["PK"]) + "\x00" + str(item["SK"])
}

func clone(item map[string]ddbtypes.AttributeValue) map[string]ddbtypes.AttributeValue {
	if item == nil {
		return nil
	}
	out := make(map[string]ddbtypes.AttributeValue, len(item))
	for k, v := range item {
		out[k] = v
	}
	return out
}

func unsupported(op, field string, expr *string) error {
	return fmt.Errorf("storetest.Mem %s: unsupported %s %q", op, field, deref(expr))
}

func deref(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

var (
	compareRE   = regexp.MustCompile(`^([#\w]+) (=|<>|<) (:\w+)$`)
	notNestedRE = regexp.MustCompile(`^attribute_not_exists\(([#\w]+)\.([#\w]+)\)$`)
	notExistsRE = regexp.MustCompile(`^attribute_not_exists\(([#\w]+)\)$`)
)

// condition evaluates attribute_exists(PK), attribute_not_exists(<name>),
// attribute_not_exists(<map>.<field>),
// "<name> = :value", "<name> <> :value", "begins_with(SK, :prefix)" and, on
// numbers or strings, "<name> < :value" clauses joined by AND, with
// groups of those joined by OR (AND binds tighter), against item (nil when
// absent).
func condition(op string, expr *string, item map[string]ddbtypes.AttributeValue,
	names map[string]string, values map[string]ddbtypes.AttributeValue) error {
	if expr == nil {
		return nil
	}
	ok, err := holds(op, "ConditionExpression", *expr, item, names, values)
	if err != nil {
		return err
	}
	if !ok {
		return &ddbtypes.ConditionalCheckFailedException{Message: expr}
	}
	return nil
}

// holds evaluates expr, in the forms condition describes, against item.
func holds(op, field, expr string, item map[string]ddbtypes.AttributeValue,
	names map[string]string, values map[string]ddbtypes.AttributeValue) (bool, error) {
	result := false
	for _, group := range strings.Split(expr, " OR ") {
		all := true
		for _, clause := range strings.Split(group, " AND ") {
			ok, known := clauseHolds(clause, item, names, values)
			if !known {
				return false, unsupported(op, field, &expr)
			}
			all = all && ok
		}
		result = result || all
	}
	return result, nil
}

func clauseHolds(clause string, item map[string]ddbtypes.AttributeValue,
	names map[string]string, values map[string]ddbtypes.AttributeValue) (holds, known bool) {
	resolve := func(n string) string {
		if resolved, ok := names[n]; ok {
			return resolved
		}
		return n
	}
	prefix := prefixRE.FindStringSubmatch(clause)
	switch m := compareRE.FindStringSubmatch(clause); {
	case len(prefix) == 2 && values[prefix[1]] != nil:
		return item != nil && strings.HasPrefix(str(item["SK"]), str(values[prefix[1]])), true
	case notNestedRE.MatchString(clause):
		path := notNestedRE.FindStringSubmatch(clause)
		parent, _ := item[resolve(path[1])].(*ddbtypes.AttributeValueMemberM)
		return parent == nil || parent.Value[resolve(path[2])] == nil, true
	case clause == "attribute_exists(PK)":
		return item != nil, true
	case notExistsRE.MatchString(clause):
		return item[resolve(notExistsRE.FindStringSubmatch(clause)[1])] == nil, true
	case len(m) == 4 && values[m[3]] != nil:
		name := resolve(m[1])
		if m[2] == "<" {
			if a, b := str(item[name]), str(values[m[3]]); a != "" && b != "" {
				return a < b, true
			}
			a, errA := strconv.ParseFloat(num(item[name]), 64)
			b, errB := strconv.ParseFloat(num(values[m[3]]), 64)
			return errA == nil && errB == nil && a < b, true
		}
		equal := item != nil && scalar(item[name]) == scalar(values[m[3]])
		// An absent item satisfies neither comparison.
		return equal == (m[2] == "=") && item != nil, true
	}
	return false, false
}

func (m *Mem) getItem(_ context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
	return &dynamodb.GetItemOutput{Item: m.Get(*in.TableName, str(in.Key["PK"]), str(in.Key["SK"]))}, nil
}

func (m *Mem) putItem(_ context.Context, in *dynamodb.PutItemInput) (*dynamodb.PutItemOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.table(*in.TableName)
	if err := condition("PutItem", in.ConditionExpression, t[key(in.Item)], in.ExpressionAttributeNames, in.ExpressionAttributeValues); err != nil {
		return nil, err
	}
	t[key(in.Item)] = clone(in.Item)
	return &dynamodb.PutItemOutput{}, nil
}

func (m *Mem) deleteItem(_ context.Context, in *dynamodb.DeleteItemInput) (*dynamodb.DeleteItemOutput, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.table(*in.TableName)
	if err := condition("DeleteItem", in.ConditionExpression, t[key(in.Key)], in.ExpressionAttributeNames, in.ExpressionAttributeValues); err != nil {
		return nil, err
	}
	delete(t, key(in.Key))
	return &dynamodb.DeleteItemOutput{}, nil
}

var (
	assignRE = regexp.MustCompile(`([^=,\s]+) = (?:(:\w+)|if_not_exists\(([#\w]+), (:\w+)\))`)
	updateRE = regexp.MustCompile(`^(?:SET (` + assignRE.String() + `(?:, ` + assignRE.String() + `)*))?(?: ?REMOVE ([#\w]+(?:, [#\w]+)*))?$`)
	prefixRE = regexp.MustCompile(`^begins_with\(SK, (:\w+)\)$`)
	queryRE  = regexp.MustCompile(`^PK = (:\w+)(?: AND begins_with\(SK, (:\w+)\)| AND SK BETWEEN (:\w+) AND (:\w+))?$`)
	liveRE   = regexp.MustCompile(`^` + types.LiveAttr + ` = (:\w+)$`)
	nameRE   = regexp.MustCompile(`[#:]?\w+`) // names, placeholders and keywords in an expression
)

// updateItem supports "[SET a = :x[, b = if_not_exists(c, :y)]] [REMOVE
// d[, e]]", creating the item when it is absent, as DynamoDB does.
// if_not_exists reads the item as it was before the update. A SET target may
// be one field of an existing map attribute ("m.f"); deeper paths are
// unsupported. A failed condition returns the item when
// ReturnValuesOnConditionCheckFailure is ALL_OLD.
func (m *Mem) updateItem(_ context.Context, in *dynamodb.UpdateItemInput) (*dynamodb.UpdateItemOutput, error) {
	match := updateRE.FindStringSubmatch(deref(in.UpdateExpression))
	if len(match) == 0 || match[0] == "" {
		return nil, unsupported("UpdateItem", "UpdateExpression", in.UpdateExpression)
	}
	name := func(n string) string {
		if resolved, ok := in.ExpressionAttributeNames[n]; ok {
			return resolved
		}
		return n
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	t := m.table(*in.TableName)
	item := t[key(in.Key)]
	if err := condition("UpdateItem", in.ConditionExpression, item, in.ExpressionAttributeNames, in.ExpressionAttributeValues); err != nil {
		var ccfe *ddbtypes.ConditionalCheckFailedException
		if errors.As(err, &ccfe) && in.ReturnValuesOnConditionCheckFailure == ddbtypes.ReturnValuesOnConditionCheckFailureAllOld {
			ccfe.Item = clone(item)
		}
		return nil, err
	}
	next := clone(in.Key)
	for k, v := range item {
		next[k] = v
	}
	for _, assign := range assignRE.FindAllStringSubmatch(match[1], -1) {
		attr, val, ifAbsent := assign[1], assign[2], assign[3]
		if ifAbsent != "" {
			val = assign[4]
		}
		v, ok := in.ExpressionAttributeValues[val]
		if !ok {
			return nil, fmt.Errorf("storetest.Mem UpdateItem: no value for %s", val)
		}
		if stored, has := item[name(ifAbsent)]; ifAbsent != "" && has {
			v = stored
		}
		parent, field, nested := strings.Cut(attr, ".")
		if !nested {
			next[name(attr)] = v
			continue
		}
		if strings.Contains(field, ".") {
			return nil, unsupported("UpdateItem", "UpdateExpression", in.UpdateExpression)
		}
		parentMap, ok := next[name(parent)].(*ddbtypes.AttributeValueMemberM)
		if !ok {
			return nil, fmt.Errorf("storetest.Mem UpdateItem: %s is not a map", parent)
		}
		fields := clone(parentMap.Value)
		fields[name(field)] = v
		next[name(parent)] = &ddbtypes.AttributeValueMemberM{Value: fields}
	}
	if remove := match[len(match)-1]; remove != "" {
		for _, attr := range strings.Split(remove, ", ") {
			delete(next, name(attr))
		}
	}
	t[key(in.Key)] = next
	return &dynamodb.UpdateItemOutput{}, nil
}

// query supports "PK = :pk [AND begins_with(SK, :prefix) | AND SK BETWEEN
// :from AND :to]" on the table and "live = :v" on the live index, with
// ScanIndexForward, Limit, ExclusiveStartKey and Select COUNT. An index
// Query also takes a FilterExpression in the forms condition supports, except
// one naming the index key, which DynamoDB refuses. As in DynamoDB, Limit and
// ScannedCount count the items before the filter.
func (m *Mem) query(_ context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
	keep, err := queryKeys(in)
	if err != nil {
		return nil, err
	}
	if in.FilterExpression != nil {
		if in.IndexName == nil {
			return nil, unsupported("Query", "FilterExpression", in.FilterExpression)
		}
		for _, name := range nameRE.FindAllString(*in.FilterExpression, -1) {
			if name == types.LiveAttr || in.ExpressionAttributeNames[name] == types.LiveAttr {
				return nil, errors.New("storetest.Mem Query: ValidationException: Filter Expression can only contain non-primary key attributes: Primary key attribute: live")
			}
		}
		if _, err := holds("Query", "FilterExpression", *in.FilterExpression, nil, in.ExpressionAttributeNames, in.ExpressionAttributeValues); err != nil {
			return nil, err
		}
	}
	m.mu.Lock()
	items := m.sorted(*in.TableName, keep)
	m.mu.Unlock()
	backward := in.ScanIndexForward != nil && !*in.ScanIndexForward
	if backward {
		slices.Reverse(items)
	}
	if start := in.ExclusiveStartKey; start != nil {
		items = slices.DeleteFunc(items, func(it map[string]ddbtypes.AttributeValue) bool {
			return backward && key(it) >= key(start) || !backward && key(it) <= key(start)
		})
	}
	out := &dynamodb.QueryOutput{}
	if in.Limit != nil && int(*in.Limit) < len(items) {
		items = items[:*in.Limit]
		last := items[len(items)-1]
		out.LastEvaluatedKey = map[string]ddbtypes.AttributeValue{"PK": last["PK"], "SK": last["SK"]}
		if in.IndexName != nil {
			out.LastEvaluatedKey[types.LiveAttr] = last[types.LiveAttr]
		}
	}
	out.ScannedCount = int32(len(items))
	if in.FilterExpression != nil {
		items = slices.DeleteFunc(items, func(it map[string]ddbtypes.AttributeValue) bool {
			ok, _ := holds("Query", "FilterExpression", *in.FilterExpression, it, in.ExpressionAttributeNames, in.ExpressionAttributeValues)
			return !ok
		})
	}
	out.Count = int32(len(items))
	if in.Select != ddbtypes.SelectCount {
		out.Items = items
	}
	return out, nil
}

// queryKeys returns the test for the items in's key condition matches. A
// live key condition needs IndexName live, a non-empty string value and, as
// on any global secondary index, no ConsistentRead. It matches the rows whose
// live attribute is that string.
func queryKeys(in *dynamodb.QueryInput) (func(map[string]ddbtypes.AttributeValue) bool, error) {
	values := in.ExpressionAttributeValues
	if live := liveRE.FindStringSubmatch(deref(in.KeyConditionExpression)); live != nil {
		switch {
		case deref(in.IndexName) != types.LiveIndex:
			return nil, fmt.Errorf("storetest.Mem Query: %q needs IndexName %q", deref(in.KeyConditionExpression), types.LiveIndex)
		case aws.ToBool(in.ConsistentRead):
			return nil, errors.New("storetest.Mem Query: ValidationException: Consistent reads are not supported on global secondary indexes")
		}
		want, ok := values[live[1]].(*ddbtypes.AttributeValueMemberS)
		switch {
		case values[live[1]] == nil:
			return nil, fmt.Errorf("storetest.Mem Query: ValidationException: An expression attribute value used in expression is not defined; attribute value: %s", live[1])
		case !ok:
			return nil, errors.New("storetest.Mem Query: ValidationException: One or more parameter values were invalid: Condition parameter type does not match schema type")
		case want.Value == "":
			return nil, errors.New("storetest.Mem Query: ValidationException: One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: live")
		}
		return func(it map[string]ddbtypes.AttributeValue) bool {
			got, ok := it[types.LiveAttr].(*ddbtypes.AttributeValueMemberS)
			return ok && got.Value == want.Value
		}, nil
	}
	if in.IndexName != nil {
		return nil, unsupported("Query", "IndexName", in.IndexName)
	}
	match := queryRE.FindStringSubmatch(deref(in.KeyConditionExpression))
	if match == nil {
		return nil, unsupported("Query", "KeyConditionExpression", in.KeyConditionExpression)
	}
	pk, prefix := str(values[match[1]]), ""
	if match[2] != "" {
		prefix = str(values[match[2]])
	}
	inRange := func(string) bool { return true }
	if match[3] != "" {
		from, to := str(values[match[3]]), str(values[match[4]])
		inRange = func(sk string) bool { return from <= sk && sk <= to }
	}
	return func(it map[string]ddbtypes.AttributeValue) bool {
		sk := str(it["SK"])
		return str(it["PK"]) == pk && strings.HasPrefix(sk, prefix) && inRange(sk)
	}, nil
}

// scan supports no filter, "SK = :sk" or "begins_with(SK, :x)" clauses
// joined by OR. The store itself runs no Scan.
func (m *Mem) scan(_ context.Context, in *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
	keep := func(string) bool { return true }
	switch expr := deref(in.FilterExpression); expr {
	case "":
	case "SK = :sk":
		want := str(in.ExpressionAttributeValues[":sk"])
		keep = func(sk string) bool { return sk == want }
	default:
		var prefixes []string
		for _, clause := range strings.Split(expr, " OR ") {
			match := prefixRE.FindStringSubmatch(clause)
			if match == nil {
				return nil, unsupported("Scan", "FilterExpression", in.FilterExpression)
			}
			prefixes = append(prefixes, str(in.ExpressionAttributeValues[match[1]]))
		}
		keep = func(sk string) bool {
			return slices.ContainsFunc(prefixes, func(p string) bool { return strings.HasPrefix(sk, p) })
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	items := m.sorted(*in.TableName, func(it map[string]ddbtypes.AttributeValue) bool { return keep(str(it["SK"])) })
	return &dynamodb.ScanOutput{Items: items, Count: int32(len(items))}, nil
}
