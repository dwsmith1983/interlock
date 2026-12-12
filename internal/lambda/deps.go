package lambda

import (
	"log/slog"
	"time"

	"github.com/dwsmith1983/interlock/internal/store"
)

// Deps holds all dependencies for Lambda handlers.
type Deps struct {
	Store              *store.Store
	ConfigCache        *store.ConfigCache
	Mapping            *store.MappingCache // the level on each published event; nil leaves it out
	SFNClient          SFNAPI
	EventBridge        EventBridgeAPI
	Scheduler          SchedulerAPI
	TriggerRunner      TriggerExecutor
	StatusChecker      StatusChecker
	HTTPClient         HTTPDoer
	SQS                SQSAPI
	StateMachineARN    string
	EventBusName       string
	SLAMonitorARN      string // target ARN for Scheduler to invoke
	SchedulerRoleARN   string // execution role for Scheduler
	SchedulerGroupName string // EventBridge Scheduler group name
	SchedulerDLQARN    string // queue for SLA alerts Scheduler could not deliver
	AlertQueueURL      string // queue the alert-dispatcher reads
	SlackBotToken      string
	SlackChannelID     string
	EventsTTLDays      int
	NowFunc            func() time.Time // returns current time; defaults to time.Now when nil
	Logger             *slog.Logger
}

// Now returns the current time using NowFunc if set, otherwise time.Now.
func (d *Deps) Now() time.Time {
	if d.NowFunc != nil {
		return d.NowFunc()
	}
	return time.Now()
}
