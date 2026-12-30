package lambda_test

import (
	"testing"
	"time"

	"github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/pkg/types"
)

func TestOverdueAfter(t *testing.T) {
	grace := types.DefaultOverdueGrace
	tests := []struct {
		name string
		cfg  *types.PipelineConfig
		want time.Duration
	}{
		{"deadline sla", &types.PipelineConfig{SLA: &types.SLAConfig{Deadline: "10:00", ExpectedDuration: "30m"}}, 30*time.Minute + grace},
		{"relative sla with expectedDuration", &types.PipelineConfig{SLA: &types.SLAConfig{MaxDuration: "2h", ExpectedDuration: "1h"}}, time.Hour + grace},
		{"relative sla without expectedDuration", &types.PipelineConfig{SLA: &types.SLAConfig{MaxDuration: "2h"}}, 2*time.Hour + grace},
		{"configured grace", &types.PipelineConfig{SLA: &types.SLAConfig{Deadline: "10:00", ExpectedDuration: "30m", OverdueGrace: "10m"}}, 40 * time.Minute},
		{"no grace", &types.PipelineConfig{SLA: &types.SLAConfig{Deadline: "10:00", ExpectedDuration: "30m", OverdueGrace: "0s"}}, 30 * time.Minute},
		{"nil cfg", nil, 0},
		{"nil sla", &types.PipelineConfig{}, 0},
		{"neither duration", &types.PipelineConfig{SLA: &types.SLAConfig{Deadline: "10:00", OverdueGrace: "10m"}}, 0},
		{"unparsable duration", &types.PipelineConfig{SLA: &types.SLAConfig{Deadline: "10:00", ExpectedDuration: "abc"}}, 0},
		{"unparsable grace", &types.PipelineConfig{SLA: &types.SLAConfig{Deadline: "10:00", ExpectedDuration: "30m", OverdueGrace: "abc"}}, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := lambda.OverdueAfter(tt.cfg); got != tt.want {
				t.Errorf("OverdueAfter = %v, want %v", got, tt.want)
			}
		})
	}
}
