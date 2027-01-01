package main

import (
	"testing"

	ilambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestValidateEnv_MissingVars(t *testing.T) {
	err := ilambda.ValidateEnv("sla-monitor")
	assert.Error(t, err, "should report missing env vars")
	assert.Contains(t, err.Error(), "CONTROL_TABLE")
	assert.Contains(t, err.Error(), "JOBLOG_TABLE")
	assert.Contains(t, err.Error(), "RERUN_TABLE")
	assert.Contains(t, err.Error(), "EVENT_BUS_NAME")
	for _, v := range []string{"SLA_MONITOR_ARN", "SCHEDULER_ROLE_ARN", "SCHEDULER_GROUP_NAME", "SLA_SCHEDULE_DLQ_ARN"} {
		assert.NotContains(t, err.Error(), v, "the SLA monitor creates no Scheduler entries")
	}
}

func TestValidateEnv_AllSet(t *testing.T) {
	envVars := map[string]string{
		"CONTROL_TABLE":  "ctl",
		"JOBLOG_TABLE":   "jl",
		"RERUN_TABLE":    "rr",
		"EVENT_BUS_NAME": "bus",
	}
	for k, v := range envVars {
		t.Setenv(k, v)
	}

	err := ilambda.ValidateEnv("sla-monitor")
	require.NoError(t, err, "should pass when all env vars are set")
}
