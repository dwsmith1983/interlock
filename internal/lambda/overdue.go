package lambda

import (
	"time"

	"github.com/dwsmith1983/interlock/pkg/types"
)

// OverdueAfter is how long after its start a run of cfg is expected to have
// finished: sla.expectedDuration, else sla.maxDuration, plus sla.overdueGrace
// (DefaultOverdueGrace when unset). It is 0 without an sla, without either
// duration, or when a duration does not parse.
func OverdueAfter(cfg *types.PipelineConfig) time.Duration {
	if cfg == nil || cfg.SLA == nil {
		return 0
	}
	run := cfg.SLA.ExpectedDuration
	if run == "" {
		run = cfg.SLA.MaxDuration
	}
	if run == "" {
		return 0
	}
	expected, err := time.ParseDuration(run)
	if err != nil {
		return 0
	}
	grace := types.DefaultOverdueGrace
	if cfg.SLA.OverdueGrace != "" {
		if grace, err = time.ParseDuration(cfg.SLA.OverdueGrace); err != nil {
			return 0
		}
	}
	return expected + grace
}
