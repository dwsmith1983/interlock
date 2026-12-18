package lambda

import (
	"context"
	"errors"
	"fmt"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	schedulerTypes "github.com/aws/aws-sdk-go-v2/service/scheduler/types"
)

// DeleteSLASchedules deletes the warning and breach schedules of one run
// date. A schedule that does not exist is not an error. Both deletes are
// tried, and their errors are returned joined. Without a Scheduler client, or
// with SKIP_SCHEDULER=true, it deletes nothing.
func DeleteSLASchedules(ctx context.Context, d *Deps, pipelineID, scheduleID, date string) error {
	if d.Scheduler == nil {
		return nil
	}
	if SkipScheduler() {
		d.Logger.InfoContext(ctx, "SKIP_SCHEDULER set, no-op DeleteSchedule for SLA schedules",
			"pipeline", pipelineID, "schedule", scheduleID, "date", date)
		return nil
	}
	var errs []error
	for _, suffix := range []string{"warning", "breach"} {
		name := SLAScheduleName(pipelineID, scheduleID, date, suffix)
		_, err := d.Scheduler.DeleteSchedule(ctx, &scheduler.DeleteScheduleInput{
			Name:      aws.String(name),
			GroupName: aws.String(d.SchedulerGroupName),
		})
		var rnf *schedulerTypes.ResourceNotFoundException
		if err != nil && !errors.As(err, &rnf) {
			errs = append(errs, fmt.Errorf("delete schedule %s: %w", name, err))
		}
	}
	return errors.Join(errs...)
}
