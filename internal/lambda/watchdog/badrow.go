package watchdog

import (
	"context"
	"errors"
	"fmt"

	lambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// splitBadRunRows walks err's tree, through both Unwrap() error and
// Unwrap() []error, into the RUN# rows that do not read and every other error.
// A nil error in the tree is skipped.
func splitBadRunRows(err error) (bad []*store.BadRunRowError, other []error) {
	var b *store.BadRunRowError
	if !errors.As(err, &b) {
		return nil, []error{err}
	}
	var inner []error
	switch e := err.(type) { //nolint:errorlint // walks the tree one level at a time
	case interface{ Unwrap() []error }:
		inner = e.Unwrap()
	case interface{ Unwrap() error }:
		inner = []error{e.Unwrap()}
	default: // b is err itself, since a BadRunRowError wraps nothing
		return []*store.BadRunRowError{b}, nil
	}
	for _, e := range inner {
		if e == nil {
			continue
		}
		eb, eo := splitBadRunRows(e)
		bad, other = append(bad, eb...), append(other, eo...)
	}
	return bad, other
}

// maxBadRunRowAlerts bounds the bad RUN# rows one pass tries to alert: every
// try counts but one that finds the problem open. Later passes try the rest.
const maxBadRunRowAlerts = 20

// badRunRowAlerts tries each bad RUN# row of one pass once (send), however
// many checks read it. Rows not tried once tried reaches maxBadRunRowAlerts
// are counted in left.
type badRunRowAlerts struct {
	seen        map[[2]string]bool
	tried, left int
}

// alert alerts the rows of bad not seen this pass and returns the failed
// writes, publishes and deletes.
func (a *badRunRowAlerts) alert(ctx context.Context, d *lambda.Deps, bad []*store.BadRunRowError) []error {
	var errs []error
	for _, b := range bad {
		k := [2]string{b.PipelineID, b.RunKey}
		if a.seen[k] {
			continue
		}
		a.seen[k] = true
		if a.tried == maxBadRunRowAlerts {
			a.left++
			continue
		}
		if err := a.send(ctx, d, b); err != nil {
			errs = append(errs, err)
		}
	}
	return errs
}

// send opens the problem for a RUN# row that does not read and, when it was
// not open, publishes WATCHDOG_DEGRADED for the pipeline, built from the row's
// reason and its key cut and quoted, never from the error text. A failed
// publish deletes the problem again, so a later pass alerts. A failed write,
// publish or delete is returned. Every try but an open problem counts as tried.
func (a *badRunRowAlerts) send(ctx context.Context, d *lambda.Deps, bad *store.BadRunRowError) error {
	p, err := d.Store.OpenBadRunRowProblem(ctx, bad.PipelineID, bad.RunKey)
	if p == nil && err == nil {
		return nil // open already
	}
	a.tried++
	if err != nil {
		return err
	}
	key := store.QuoteValue(bad.RunKey)
	msg := fmt.Sprintf("RUN# row %s cannot be read (%s): no run reconciliation for %s, nor any check that reads the row, until it is fixed or deleted",
		key, bad.Reason, bad.PipelineID)
	detail := map[string]interface{}{"kind": "bad-run-row", "runKey": key, "reason": bad.Reason}
	if err = lambda.PublishEvent(ctx, d, string(types.EventWatchdogDegraded), bad.PipelineID, "", p.Date, msg, detail); err == nil {
		return nil
	}
	clearCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), markerClearTimeout)
	defer cancel()
	_, delErr := d.Store.DeleteProblem(clearCtx, *p)
	return errors.Join(err, delErr)
}
