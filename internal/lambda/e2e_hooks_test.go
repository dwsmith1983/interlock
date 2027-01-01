//go:build e2e

package lambda_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/store"
)

// servedTime is what the test clock server always answers.
var servedTime = time.Date(2026, 3, 10, 12, 0, 0, 0, time.UTC)

// startTestClock serves servedTime and points E2E_CLOCK_URL at it.
func startTestClock(t *testing.T) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintln(w, servedTime.Format(time.RFC3339))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("E2E_CLOCK_URL", srv.URL)
}

// TestApplyE2EHooks_SetsClock: d and its store, when it has one, read time
// from the served clock.
func TestApplyE2EHooks_SetsClock(t *testing.T) {
	startTestClock(t)

	for name, d := range map[string]*lambda.Deps{"with a store": {Store: &store.Store{}}, "without a store": {}} {
		t.Run(name, func(t *testing.T) {
			lambda.ApplyE2EHooks(d)

			if got := d.Now(); !got.Equal(servedTime) {
				t.Errorf("d.Now() = %v, want %v", got, servedTime)
			}
			if d.Store != nil && (d.Store.Now == nil || !d.Store.Now().Equal(servedTime)) {
				t.Errorf("d.Store.Now not set to the served clock")
			}
		})
	}
}
