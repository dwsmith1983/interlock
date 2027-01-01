//go:build e2e

package lambda

import (
	"os"

	"github.com/dwsmith1983/interlock/internal/e2ehooks"
)

// ApplyE2EHooks rewires d for an e2e run: it reads time from the clock served
// at E2E_CLOCK_URL (for d and d.Store). It panics when E2E_CLOCK_URL is empty
// or the clock is unreachable: an e2e binary must never run on the wall clock.
func ApplyE2EHooks(d *Deps) {
	clock := e2ehooks.HTTPClock(os.Getenv("E2E_CLOCK_URL"))
	d.NowFunc = clock
	if d.Store != nil {
		d.Store.Now = clock
	}
}
