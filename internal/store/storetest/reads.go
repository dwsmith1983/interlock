package storetest

import (
	"context"
	"maps"
	"sync"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
)

// ReadKey is one kind of read ("Scan", "Query" or "GetItem") on one table.
type ReadKey struct{ Op, Table string }

// Tally is the successful calls of one ReadKey and the items they read, as
// DynamoDB bills them.
type Tally struct{ Calls, Items int }

// Reads counts the reads made through a FakeDynamo; see CountReads.
type Reads struct {
	mu      sync.Mutex
	tallies map[ReadKey]Tally
}

// CountReads wraps f's GetItem, Query and Scan hooks so each successful call
// is counted, and returns the counts. A Scan reads every item of its table,
// taken from mem at the time of the call, before any filter; a Query reads
// its ScannedCount (the items its key condition matched, up to its Limit,
// before any filter); a GetItem reads one item, found or not. Install any
// other hook on f before CountReads: one installed after it that answers
// without calling the hook it replaced is not counted.
func CountReads(f *FakeDynamo, mem *Mem) *Reads {
	r := &Reads{tallies: map[ReadKey]Tally{}}
	inner := *f
	f.GetItemFn = func(ctx context.Context, in *dynamodb.GetItemInput) (*dynamodb.GetItemOutput, error) {
		out, err := inner.GetItem(ctx, in)
		r.add(err, "GetItem", in.TableName, 1)
		return out, err
	}
	f.QueryFn = func(ctx context.Context, in *dynamodb.QueryInput) (*dynamodb.QueryOutput, error) {
		out, err := inner.Query(ctx, in)
		if err == nil {
			r.add(nil, "Query", in.TableName, int(out.ScannedCount))
		}
		return out, err
	}
	f.ScanFn = func(ctx context.Context, in *dynamodb.ScanInput) (*dynamodb.ScanOutput, error) {
		size := len(mem.Items(aws.ToString(in.TableName)))
		out, err := inner.Scan(ctx, in)
		r.add(err, "Scan", in.TableName, size)
		return out, err
	}
	return r
}

func (r *Reads) add(err error, op string, table *string, items int) {
	if err != nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	k := ReadKey{Op: op, Table: aws.ToString(table)}
	t := r.tallies[k]
	r.tallies[k] = Tally{Calls: t.Calls + 1, Items: t.Items + items}
}

// Tallies returns a copy of the counts so far.
func (r *Reads) Tallies() map[ReadKey]Tally {
	r.mu.Lock()
	defer r.mu.Unlock()
	return maps.Clone(r.tallies)
}
