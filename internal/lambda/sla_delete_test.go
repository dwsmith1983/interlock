package lambda_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulerTypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dwsmith1983/interlock/internal/lambda"
)

// failingDeleter records each schedule name it is asked to delete and
// answers with errs[name], or success.
type failingDeleter struct {
	recordingScheduler
	errs map[string]error
}

func (f *failingDeleter) DeleteSchedule(_ context.Context, in *scheduler.DeleteScheduleInput, _ ...func(*scheduler.Options)) (*scheduler.DeleteScheduleOutput, error) {
	f.deleted = append(f.deleted, aws.ToString(in.Name)+"@"+aws.ToString(in.GroupName))
	return &scheduler.DeleteScheduleOutput{}, f.errs[aws.ToString(in.Name)]
}

func TestDeleteSLASchedules(t *testing.T) {
	const warning, breach = "p-cron-2026-03-10-sla-warning", "p-cron-2026-03-10-sla-breach"
	both := []string{warning + "@interlock-sla", breach + "@interlock-sla"}
	// The SDK returns the typed error wrapped in its operation error.
	notFound := fmt.Errorf("operation DeleteSchedule: %w", &schedulerTypes.ResourceNotFoundException{Message: aws.String("no schedule")})
	throttled, internal := errors.New("throttled"), errors.New("internal service error")
	tests := []struct {
		name           string
		skip, noClient bool
		errs           map[string]error
		want           []string
		wantErrs       []error  // each must be in the returned error's chain
		named, unnamed []string // schedule names the error text must, and must not, hold
	}{
		{name: "both deleted", want: both},
		{name: "a schedule that does not exist is not an error", errs: map[string]error{warning: notFound, breach: notFound}, want: both},
		{name: "a failed delete is returned after both are tried", errs: map[string]error{warning: throttled}, want: both,
			wantErrs: []error{throttled}, named: []string{warning}, unnamed: []string{breach}},
		{name: "both failed deletes are returned", errs: map[string]error{warning: throttled, breach: internal}, want: both,
			wantErrs: []error{throttled, internal}, named: []string{warning, breach}},
		{name: "a missing schedule next to a failed delete", errs: map[string]error{warning: notFound, breach: internal}, want: both,
			wantErrs: []error{internal}, named: []string{breach}, unnamed: []string{warning}},
		{name: "SKIP_SCHEDULER deletes nothing", skip: true},
		{name: "no Scheduler client deletes nothing", noClient: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("SKIP_SCHEDULER", "")
			if tt.skip {
				t.Setenv("SKIP_SCHEDULER", "true")
			}
			sched := &failingDeleter{errs: tt.errs}
			d := newSchedulerDeps(&sched.recordingScheduler)
			d.Scheduler = sched
			if tt.noClient {
				d.Scheduler = nil
			}

			err := lambda.DeleteSLASchedules(context.Background(), d, "p", "cron", "2026-03-10")

			assert.Equal(t, tt.want, sched.deleted)
			if tt.wantErrs == nil {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			for _, want := range tt.wantErrs {
				assert.ErrorIs(t, err, want)
			}
			for _, name := range tt.named {
				assert.Contains(t, err.Error(), name)
			}
			for _, name := range tt.unnamed {
				assert.NotContains(t, err.Error(), name)
			}
		})
	}
}
