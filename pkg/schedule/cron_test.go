package schedule_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/dwsmith1983/interlock/pkg/schedule"
)

func TestParseCron(t *testing.T) {
	tests := []struct {
		name, expr string
		wantErr    bool
	}{
		{"five fields", "0 8 * * 1-5", false},
		{"four fields", "0 8 * *", true},
		{"descriptor", "@daily", true},
		{"time zone prefix", "TZ=UTC 0 8 * * *", true},
		{"time zone prefix with no spaces", "TZ=UTC\t0\t8\t*\t*", true},
		{"field of only commas", "0 8 , * *", true},
		{"out of range", "0 25 * * *", true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			spec, err := schedule.ParseCron(tt.expr)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.NotNil(t, spec)
		})
	}
}
