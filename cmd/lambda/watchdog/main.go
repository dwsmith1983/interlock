// watchdog Lambda runs periodic health checks for the pipeline framework.
// It detects stale trigger executions (Step Function timeouts) and missed
// cron schedules, publishing events to EventBridge. Invoked by EventBridge
// on a regular interval (e.g. every 5 minutes).
package main

import (
	"context"
	"log/slog"
	"os"
	"time"

	"github.com/aws/aws-lambda-go/lambda"
	awsconfig "github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/eventbridge"
	"github.com/aws/aws-sdk-go-v2/service/scheduler"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	ilambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/lambda/watchdog"
	"github.com/dwsmith1983/interlock/internal/store"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if err := ilambda.ValidateEnv("watchdog"); err != nil {
		logger.Error("environment validation failed", "error", err)
		os.Exit(1)
	}

	cfg, err := awsconfig.LoadDefaultConfig(context.Background())
	if err != nil {
		logger.Error("failed to load AWS config", "error", err)
		os.Exit(1)
	}

	ddbClient := dynamodb.NewFromConfig(cfg)
	s := &store.Store{
		Client:       ddbClient,
		ControlTable: os.Getenv("CONTROL_TABLE"),
		JobLogTable:  os.Getenv("JOBLOG_TABLE"),
		RerunTable:   os.Getenv("RERUN_TABLE"),
	}
	cache := store.NewConfigCache(s, 5*time.Minute)
	cache.Logger = logger
	cache.Mapping = store.NewMappingCache(s, 5*time.Minute)

	deps := &ilambda.Deps{
		Store:              s,
		ConfigCache:        cache,
		Mapping:            cache.Mapping,
		SFNClient:          sfn.NewFromConfig(cfg),
		StateMachineARN:    os.Getenv("STATE_MACHINE_ARN"),
		EventBridge:        eventbridge.NewFromConfig(cfg),
		EventBusName:       os.Getenv("EVENT_BUS_NAME"),
		Scheduler:          scheduler.NewFromConfig(cfg),
		SLAMonitorARN:      os.Getenv("SLA_MONITOR_ARN"),
		SchedulerRoleARN:   os.Getenv("SCHEDULER_ROLE_ARN"),
		SchedulerGroupName: os.Getenv("SCHEDULER_GROUP_NAME"),
		SchedulerDLQARN:    os.Getenv("SLA_SCHEDULE_DLQ_ARN"),
		Logger:             logger,
	}
	ilambda.ApplyE2EHooks(deps, cfg)

	lambda.Start(func(ctx context.Context) error {
		return watchdog.HandleWatchdog(ctx, deps)
	})
}
