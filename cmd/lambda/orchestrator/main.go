// orchestrator Lambda is the multi-mode "brain" of the Step Function
// workflow. It handles evaluate, trigger, check-job, and post-run modes
// delegated by the state machine.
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
	"github.com/aws/aws-sdk-go-v2/service/secretsmanager"
	"github.com/aws/aws-sdk-go-v2/service/sfn"

	ilambda "github.com/dwsmith1983/interlock/internal/lambda"
	"github.com/dwsmith1983/interlock/internal/lambda/orchestrator"
	"github.com/dwsmith1983/interlock/internal/store"
	"github.com/dwsmith1983/interlock/internal/telemetry"
	"github.com/dwsmith1983/interlock/internal/trigger"
	"github.com/dwsmith1983/interlock/pkg/types"
)

// statusCheckerAdapter wraps trigger.Runner to satisfy ilambda.StatusChecker.
type statusCheckerAdapter struct {
	runner *trigger.Runner
}

func (a *statusCheckerAdapter) CheckStatus(ctx context.Context, triggerType types.TriggerType, metadata map[string]interface{}, headers map[string]string) (ilambda.StatusResult, error) {
	result, err := a.runner.CheckStatus(ctx, triggerType, metadata, headers)
	if err != nil {
		return ilambda.StatusResult{}, err
	}
	return ilambda.StatusResult{
		State:           string(result.State),
		Message:         result.Message,
		FailureCategory: result.FailureCategory,
	}, nil
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))

	if err := ilambda.ValidateEnv("orchestrator"); err != nil {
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

	tel, telShutdown, err := telemetry.NewTelemetry(context.Background(), "interlock-orchestrator")
	if err != nil {
		logger.Error("failed to init telemetry", "error", err)
		os.Exit(1)
	}
	_ = telShutdown // shutdown reserved for Lambda container termination, not per-invocation

	// Trigger auth tokens can come from Secrets Manager instead of plain
	// Lambda environment variables.
	if secretARN := os.Getenv("TRIGGER_SECRETS_ARN"); secretARN != "" {
		smClient := secretsmanager.NewFromConfig(cfg)
		if err := trigger.LoadSecretEnv(context.Background(), smClient, secretARN); err != nil {
			logger.Error("failed to load trigger secrets", "arn", secretARN, "error", err)
			os.Exit(1)
		}
	}

	runner := trigger.NewRunner(trigger.WithLogger(logger))
	deps := &ilambda.Deps{
		Store:           s,
		ConfigCache:     cache,
		Mapping:         cache.Mapping,
		SFNClient:       sfn.NewFromConfig(cfg),
		EventBridge:     eventbridge.NewFromConfig(cfg),
		TriggerRunner:   runner,
		StatusChecker:   &statusCheckerAdapter{runner: runner},
		StateMachineARN: os.Getenv("STATE_MACHINE_ARN"),
		EventBusName:    os.Getenv("EVENT_BUS_NAME"),
		Logger:          logger,
	}
	ilambda.ApplyE2EHooks(deps, cfg)

	lambda.Start(func(ctx context.Context, input ilambda.OrchestratorInput) (ilambda.OrchestratorOutput, error) {
		defer func() {
			if err := tel.Flush(context.Background()); err != nil {
				logger.Warn("telemetry flush failed", "error", err)
			}
		}()
		return orchestrator.HandleOrchestrator(ctx, deps, input)
	})
}
