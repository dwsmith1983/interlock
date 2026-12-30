// Package types defines the public domain types for the Interlock STAMP-based safety framework.
package types

import (
	"encoding/json"
	"slices"
	"time"
)

// PipelineConfig is the full configuration for a pipeline, loaded from YAML.
type PipelineConfig struct {
	Pipeline   PipelineIdentity `yaml:"pipeline" json:"pipeline"`
	Schedule   ScheduleConfig   `yaml:"schedule" json:"schedule"`
	SLA        *SLAConfig       `yaml:"sla,omitempty" json:"sla,omitempty"`
	Validation ValidationConfig `yaml:"validation" json:"validation"`
	Job        JobConfig        `yaml:"job" json:"job"`
	PostRun    *PostRunConfig   `yaml:"postRun,omitempty" json:"postRun,omitempty"`
	DryRun     bool             `yaml:"dryRun,omitempty" json:"dryRun,omitempty"`
}

// PipelineIdentity holds pipeline metadata.
type PipelineIdentity struct {
	ID          string `yaml:"id" json:"id"`
	Owner       string `yaml:"owner,omitempty" json:"owner,omitempty"`
	Description string `yaml:"description,omitempty" json:"description,omitempty"`
}

// ScheduleConfig defines when evaluation starts and how often to retry.
type ScheduleConfig struct {
	Cron       string            `yaml:"cron,omitempty" json:"cron,omitempty"`
	Timezone   string            `yaml:"timezone,omitempty" json:"timezone,omitempty"`
	Trigger    *TriggerCondition `yaml:"trigger,omitempty" json:"trigger,omitempty"`
	Exclude    *ExclusionConfig  `yaml:"exclude,omitempty" json:"exclude,omitempty"`
	Include    *InclusionConfig  `yaml:"include,omitempty" json:"include,omitempty"`
	Time       string            `yaml:"time,omitempty" json:"time,omitempty"`
	Period     string            `yaml:"period,omitempty" json:"period,omitempty"` // a SchedulePeriod value; empty means previous
	Order      string            `yaml:"order,omitempty" json:"order,omitempty"`   // a ScheduleOrder value; empty means linear
	Evaluation EvaluationWindow  `yaml:"evaluation" json:"evaluation"`
}

// The schedule.period values: a cron fire starts the run of the period (local
// day or hour) just before the one holding it, or of the one holding it.
const (
	SchedulePeriodPrevious = "previous"
	SchedulePeriodCurrent  = "current"
)

// The schedule.order values: a linear pipeline's runs follow one another, and
// a concurrent pipeline's runs are independent.
const (
	ScheduleOrderLinear     = "linear"
	ScheduleOrderConcurrent = "concurrent"
)

// InclusionConfig defines explicit dates when a pipeline SHOULD run.
// Mutually exclusive with Cron.
type InclusionConfig struct {
	Dates []string `yaml:"dates" json:"dates"` // YYYY-MM-DD
}

// TriggerCondition defines which sensor write starts evaluation. Every
// pipeline sets one, with a Cutoff.
type TriggerCondition struct {
	Key   string      `yaml:"key" json:"key"`
	Check CheckOp     `yaml:"check" json:"check"`
	Field string      `yaml:"field" json:"field"`
	Value interface{} `yaml:"value" json:"value"`
	// Cutoff is the latest automatic start, ":MM" (hourly) or "HH:MM"
	// (daily), in schedule.timezone (falling back to sla.timezone, then UTC).
	// It is required. A run date with a RUN# row and no trigger by then is
	// closed with one SENSOR_DEADLINE_EXPIRED; only a RERUN_REQUEST runs it.
	Cutoff string `yaml:"cutoff,omitempty" json:"cutoff,omitempty"`
	// CutoffDayOffset is the number of days after the run date a daily
	// cutoff falls on; 0 means the same day.
	CutoffDayOffset int `yaml:"cutoffDayOffset,omitempty" json:"cutoffDayOffset,omitempty"`
}

// ExclusionConfig defines when a pipeline should NOT run.
type ExclusionConfig struct {
	Weekends bool     `yaml:"weekends,omitempty" json:"weekends,omitempty"`
	Dates    []string `yaml:"dates,omitempty" json:"dates,omitempty"`
	// Calendars names shared calendars in the mapping row.
	Calendars []string `yaml:"calendars,omitempty" json:"calendars,omitempty"`
	// Skip holds the date ranges of Calendars, filled in by the config cache
	// when it loads the config and by Store.GetResolvedConfig; it is never
	// read from or written to a row.
	Skip []DateRange `yaml:"-" json:"-"`
}

// EvaluationWindow defines how long and how often to validate.
type EvaluationWindow struct {
	Window   string `yaml:"window" json:"window"`     // e.g. "1h"
	Interval string `yaml:"interval" json:"interval"` // e.g. "5m"
}

// SLAConfig defines pipeline deadlines (observational, never stops execution).
type SLAConfig struct {
	Deadline          string `yaml:"deadline,omitempty" json:"deadline,omitempty"`                   // "HH:MM" wall-clock deadline
	DeadlineDayOffset int    `yaml:"deadlineDayOffset,omitempty" json:"deadlineDayOffset,omitempty"` // days after the execution date a daily deadline falls on; 0 = same day
	ExpectedDuration  string `yaml:"expectedDuration,omitempty" json:"expectedDuration,omitempty"`   // e.g. "30m"
	MaxDuration       string `yaml:"maxDuration,omitempty" json:"maxDuration,omitempty"`             // e.g. "2h"; relative SLA from first sensor arrival
	Timezone          string `yaml:"timezone,omitempty" json:"timezone,omitempty"`
	OverdueGrace      string `yaml:"overdueGrace,omitempty" json:"overdueGrace,omitempty"` // e.g. "30m"; added to the expected run time for the overdue time
}

// ValidationConfig defines the rules that must pass before triggering.
type ValidationConfig struct {
	Trigger string           `yaml:"trigger" json:"trigger"` // "ALL" or "ANY"
	Rules   []ValidationRule `yaml:"rules" json:"rules"`
}

// ValidationRule is a single declarative check against a sensor key.
type ValidationRule struct {
	Key   string      `yaml:"key" json:"key"`     // e.g. "silver-orders-complete", matching SENSOR#silver-orders-complete
	Check CheckOp     `yaml:"check" json:"check"` // equals, gte, lte, gt, lt, exists, age_lt
	Field string      `yaml:"field,omitempty" json:"field,omitempty"`
	Value interface{} `yaml:"value,omitempty" json:"value,omitempty"`
}

// CheckOp is a validation rule operator.
type CheckOp string

const (
	CheckEquals CheckOp = "equals"
	CheckGTE    CheckOp = "gte"
	CheckLTE    CheckOp = "lte"
	CheckGT     CheckOp = "gt"
	CheckLT     CheckOp = "lt"
	CheckExists CheckOp = "exists"
	CheckAgeLT  CheckOp = "age_lt"
)

// JobConfig defines what to trigger and how many retries.
type JobConfig struct {
	Type                 TriggerType            `yaml:"type" json:"type"`
	Config               map[string]interface{} `yaml:"config" json:"config"`
	MaxRetries           int                    `yaml:"maxRetries,omitempty" json:"maxRetries,omitempty"`
	JobPollWindowSeconds *int                   `yaml:"jobPollWindowSeconds,omitempty" json:"jobPollWindowSeconds,omitempty"`
	MaxDriftReruns       *int                   `yaml:"maxDriftReruns,omitempty" json:"maxDriftReruns,omitempty"`
	MaxAutoRerunAge      string                 `yaml:"maxAutoRerunAge,omitempty" json:"maxAutoRerunAge,omitempty"`
	MaxManualReruns      *int                   `yaml:"maxManualReruns,omitempty" json:"maxManualReruns,omitempty"`
	MaxCodeRetries       *int                   `yaml:"maxCodeRetries,omitempty" json:"maxCodeRetries,omitempty"`
}

// IntOrDefault returns *p if non-nil, otherwise def.
func IntOrDefault(p *int, def int) int {
	if p != nil {
		return *p
	}
	return def
}

// DefaultEvaluationWindow is how long a run keeps evaluating its validation
// rules when schedule.evaluation.window is unset.
const DefaultEvaluationWindow = time.Hour

// DefaultEvaluationInterval is the time between evaluations when
// schedule.evaluation.interval is unset.
const DefaultEvaluationInterval = 5 * time.Minute

// DefaultJobPollWindowSeconds is how long a run polls its job for completion
// when job.jobPollWindowSeconds is unset or 0.
const DefaultJobPollWindowSeconds = 3600

// DefaultOverdueGrace is the time added to a run's expected duration for its
// overdue time when sla.overdueGrace is unset.
const DefaultOverdueGrace = 30 * time.Minute

// DefaultPostRunWatchWindow is how long a completed date is watched when
// postRun.watchWindow is unset.
const DefaultPostRunWatchWindow = 4 * time.Hour

// DefaultMaxAutoRerunAge is how long after completedAt a date may still be
// rerun automatically (late data or drift) when job.maxAutoRerunAge is unset.
const DefaultMaxAutoRerunAge = 120 * time.Hour

// DefaultMaxDriftReruns is how many automatic reruns (data-drift and
// late-data together) a date gets when job.maxDriftReruns is unset.
const DefaultMaxDriftReruns = 2

// DefaultPostRunSensorTimeout is the watchdog's grace period for post-run
// sensors when postRun.sensorTimeout is unset.
const DefaultPostRunSensorTimeout = 2 * time.Hour

// RetryDelayBaseSeconds and RetryDelayCapSeconds bound the wait before a
// job-failure retry: one minute doubling per retry, at most 15 minutes.
const (
	RetryDelayBaseSeconds = 60
	RetryDelayCapSeconds  = 900
)

// RetryDelaySeconds is the wait before retry number retry (1 is the first):
// 60, 120, 240, 480, then 900. Zero or less gives 0.
func RetryDelaySeconds(retry int) int {
	if retry <= 0 {
		return 0
	}
	delay := RetryDelayBaseSeconds
	for n := 1; n < retry && delay < RetryDelayCapSeconds; n++ {
		delay *= 2
	}
	return min(delay, RetryDelayCapSeconds)
}

// PostRunConfig defines optional post-completion validation.
type PostRunConfig struct {
	Evaluation     *EvaluationWindow `yaml:"evaluation,omitempty" json:"evaluation,omitempty"`
	Rules          []ValidationRule  `yaml:"rules" json:"rules"`
	SensorTimeout  string            `yaml:"sensorTimeout,omitempty" json:"sensorTimeout,omitempty"`   // e.g. "2h"; default 2h
	DriftThreshold *float64          `yaml:"driftThreshold,omitempty" json:"driftThreshold,omitempty"` // minimum absolute delta to trigger drift; default 0 (any change)
	DriftField     string            `yaml:"driftField,omitempty" json:"driftField,omitempty"`         // sensor field for drift comparison; default "sensor_count"
	// WatchWindow is how long after a run completes its date is watched for
	// late data, drift and the post-run checks, a Go duration such as "6h";
	// default 4h.
	WatchWindow string `yaml:"watchWindow,omitempty" json:"watchWindow,omitempty"`
}

func shallowCopyMap(src map[string]interface{}) map[string]interface{} {
	dst := make(map[string]interface{}, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// DeepCopy returns a deep copy of the PipelineConfig. Struct-typed fields,
// pointer fields, slices, and maps are copied so mutations to the copy do not
// affect the original. The interface{}-typed Value fields on ValidationRule and
// TriggerCondition are shallow-copied; in practice these hold YAML-decoded
// primitives (string, float64, bool).
func (c *PipelineConfig) DeepCopy() *PipelineConfig {
	cp := *c

	// Schedule pointer fields
	if c.Schedule.Trigger != nil {
		t := *c.Schedule.Trigger
		cp.Schedule.Trigger = &t
	}
	if c.Schedule.Exclude != nil {
		ex := *c.Schedule.Exclude
		ex.Dates = slices.Clone(c.Schedule.Exclude.Dates)
		ex.Calendars = slices.Clone(c.Schedule.Exclude.Calendars)
		ex.Skip = slices.Clone(c.Schedule.Exclude.Skip)
		cp.Schedule.Exclude = &ex
	}
	if c.Schedule.Include != nil {
		inc := *c.Schedule.Include
		inc.Dates = slices.Clone(c.Schedule.Include.Dates)
		cp.Schedule.Include = &inc
	}

	// SLA
	if c.SLA != nil {
		s := *c.SLA
		cp.SLA = &s
	}

	// Validation rules slice
	cp.Validation.Rules = slices.Clone(c.Validation.Rules)

	// Job pointer fields
	if c.Job.JobPollWindowSeconds != nil {
		v := *c.Job.JobPollWindowSeconds
		cp.Job.JobPollWindowSeconds = &v
	}
	if c.Job.MaxDriftReruns != nil {
		v := *c.Job.MaxDriftReruns
		cp.Job.MaxDriftReruns = &v
	}
	if c.Job.MaxManualReruns != nil {
		v := *c.Job.MaxManualReruns
		cp.Job.MaxManualReruns = &v
	}
	if c.Job.MaxCodeRetries != nil {
		v := *c.Job.MaxCodeRetries
		cp.Job.MaxCodeRetries = &v
	}

	// Job.Config map — JSON roundtrip for map[string]interface{} with shallow-copy fallback.
	if c.Job.Config != nil {
		data, err := json.Marshal(c.Job.Config)
		if err == nil {
			cp.Job.Config = make(map[string]interface{}, len(c.Job.Config))
			if err := json.Unmarshal(data, &cp.Job.Config); err != nil {
				cp.Job.Config = shallowCopyMap(c.Job.Config)
			}
		} else {
			cp.Job.Config = shallowCopyMap(c.Job.Config)
		}
	}

	// PostRun
	if c.PostRun != nil {
		pr := *c.PostRun
		pr.Rules = slices.Clone(c.PostRun.Rules)
		if c.PostRun.Evaluation != nil {
			ev := *c.PostRun.Evaluation
			pr.Evaluation = &ev
		}
		if c.PostRun.DriftThreshold != nil {
			v := *c.PostRun.DriftThreshold
			pr.DriftThreshold = &v
		}
		cp.PostRun = &pr
	}

	return &cp
}
