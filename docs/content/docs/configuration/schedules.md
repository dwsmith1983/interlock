---
title: Schedules & SLA
weight: 2
description: Cron schedules, timezone handling, evaluation windows, trigger conditions, and SLA deadlines.
---

## Schedule Configuration

The `schedule` block controls when and how the pipeline evaluates readiness. Schedules use cron expressions and support evaluation windows with configurable polling intervals.

```yaml
schedule:
  cron: "0 8 * * *"
  timezone: UTC
  trigger:
    key: upstream-complete
    check: equals
    field: status
    value: ready
    cutoff: "12:00"
    cutoffDayOffset: 1   # after the 08:00 start-by the next day
  evaluation:
    window: 1h
    interval: 5m
```

### Schedule Fields

| Field | Type | Required | Description |
|---|---|---|---|
| `cron` | string | `cron` or `include` | Five-field cron expression (minute, hour, day of month, month, day of week), evaluated in `timezone`. A fire is a run's start-by time, not its start: a sensor write starts the run (see [Sensor-Started Runs](#sensor-started-runs)) |
| `timezone` | string | no | IANA time zone name (for example `America/New_York`) for the cron, the cutoff, exclusions and inclusion dates; `sla.deadline` uses `sla.timezone`. Empty means `UTC`, except that the cutoff then uses `sla.timezone` when that is set. An unknown name, or `Local`, rejects the config as `CONFIG_INVALID` |
| `trigger` | object | yes | Condition that activates the evaluation loop, with the [cutoff](#cutoff) for its latest automatic start (see below). A config without one is rejected as `CONFIG_INVALID` |
| `evaluation` | object | no | Window and interval settings for the evaluation loop |
| `exclude` | object | no | Dates the pipeline does not run (see [Calendar Exclusions](#calendar-exclusions)) |
| `include` | object | `cron` or `include` | `dates` (`YYYY-MM-DD` list) the pipeline is expected to run on; the watchdog publishes `IRREGULAR_SCHEDULE_MISSED` for a date with no trigger row once that date has begun in `timezone` (UTC when unset). It checks only dates from the last 8 days, at most the 3 most recent, so a missed date older than that is not reported. It does not stop runs on other dates. Not allowed with `cron` |
| `time` | string | no | `HH:MM` with a two-digit hour (`00:00` to `23:59`) in `timezone`: on an `include` date, the missed-date check waits until this time. Without it the check fires at local midnight of the date, so set `time` to avoid an alert before the run is due. Used only with `include`. Another format (`9:00`, `24:00`, `:30`), `time` without `include`, or `time` with `cron` rejects the config as `CONFIG_INVALID` |
| `order` | string | no | `linear` (the default) when each run follows the one before it, `concurrent` when runs are independent of each other. Interlock validates the value and does not act on it yet. Another value rejects the config as `CONFIG_INVALID` |
| `period` | string | no | `previous` (the default) or `current`: which run a cron fire is the start-by of. With `previous` a fire is the start-by of the run of the period before it (the 08:00 fire on 2026-03-11 for the run of 2026-03-10), with `current` of the run of its own period (see [Cron-Based Schedules](#cron-based-schedules)). Another value rejects the config as `CONFIG_INVALID` |

Every pipeline sets `cron` or `include`, so that Interlock can watch each run against its expected times. A config with neither is rejected as `CONFIG_INVALID` with the reason `schedule.cron or schedule.include is required: Interlock watches each run against its expected times`. The schedule ID in trigger rows, execution names and events is `cron` for a pipeline with `cron` and `stream` for one with `include`.

### Times and DST

Every time of day in a schedule (a cron time, `time` on an include date, the cutoff and `sla.deadline`) is a wall-clock time in its zone. It moves with daylight saving time, as a business's opening hours do: `07:00` is 07:00 local time in winter and in summer. On the days the clocks change:

- A time that does not exist that day, inside the spring-forward gap, falls at the end of the gap. In New York on 2026-03-08, 02:30 is 03:00 EDT, so a daily run whose cron time, cutoff or deadline is 02:30 keeps its start-by time, cutoff and SLA alerts that day.
- A time that occurs twice at fall-back falls at its first occurrence, once.
- A local hour that does not exist has no hourly run date (`2026-03-08T02` in New York), and an hourly run date skips cron fires inside a gap, so its start-by time is its own first fire. In zones whose gap does not line up with whole hours (Lord Howe Island moves its clocks by 30 minutes, the Chatham Islands change at 02:45), an hour that is partly in the gap and whose only cron fire is inside the gap has no run. An hourly `:MM` cutoff or deadline that falls in the missing hour is at the end of the gap.

### Trigger Condition

The `trigger` inside `schedule` defines the condition that activates the pipeline evaluation loop. This is separate from the `validation` rules that determine readiness.

```yaml
schedule:
  trigger:
    key: upstream-complete
    check: equals
    field: status
    value: ready
    cutoff: "12:00"
    cutoffDayOffset: 1
```

When the trigger condition is met (e.g., an upstream pipeline signals completion), the evaluation loop begins. The loop then evaluates the full set of `validation` rules at the configured interval.

| Field | Type | Description |
|---|---|---|
| `key` | string | Sensor key whose writes are checked: `SENSOR#<key>`, or a per-period `SENSOR#<key>#<period>` such as `SENSOR#orders#2026-03-10`. A sensor whose key only begins with it, such as `SENSOR#orders-count`, is not checked. Required; it may not contain `#` or be one of Interlock's own sensor row names (see [Rule Fields](../pipelines/#rule-fields)) |
| `check` | string | Operator, as in validation rules; required |
| `field` | string | Field in the sensor's `data` map (required for every check but `exists`) |
| `value` | any | Value to compare against (not needed for `exists`): required for `equals`, a finite number for `gt`, `gte`, `lt` and `lte`, a positive Go duration for `age_lt` |
| `cutoff`, `cutoffDayOffset` | | `cutoff` is required; see [Cutoff](#cutoff) |

The trigger condition uses the same check syntax as validation rules: `exists`, `equals`, `gt`, `gte`, `lt`, `lte`, `age_lt`. A condition that can never pass, such as `check: eq` or an `age_lt` of `1d`, is rejected as `CONFIG_INVALID`.

### Cutoff

The cutoff is the latest automatic start of a run date, and every pipeline sets one: a config without `schedule.trigger.cutoff` is rejected as `CONFIG_INVALID`. Past it the date is closed with `SENSOR_DEADLINE_EXPIRED` and only a `RERUN_REQUEST` ([row format](../../guides/shared-deployment/#writing-sensor-data-and-rerun-requests)) runs it, so no date starts on its own at an arbitrary age. Until then Interlock keeps waiting for readiness, and the start-by check (`schedule.cron`) and the SLA warning and breach are what alert. A run that starts one minute before the cutoff made it.

```yaml
schedule:
  timezone: America/New_York
  trigger:
    key: upstream-complete
    check: equals
    field: status
    value: ready
    cutoff: "02:00"
    cutoffDayOffset: 1
```

| Field | Type | Default | Description |
|---|---|---|---|
| `cutoff` | string | required, no default | `HH:MM` for daily run dates, `:MM` for hourly ones |
| `cutoffDayOffset` | int | `0` | Days after the run date a daily cutoff falls on, 0 to 7 |

A daily cutoff falls on the run date plus `cutoffDayOffset` days, at that wall-clock time in `schedule.timezone` (or `sla.timezone` when that is not set, else UTC). Above, the run for 2026-03-10 must start by 2026-03-11 02:00 New York time. An hourly `:MM` cutoff falls at minute MM of the hour after the run's hour: run `2026-03-10T10` with `cutoff: ":15"` must start by 11:15. A cutoff is never earlier than its wall time: one inside a spring-forward gap falls at the end of the gap (02:30 becomes 03:00), and a time repeated at fall-back falls at its first occurrence. A non-zero offset is rejected with an hourly cutoff.

The cutoff applies to daily and hourly run keys alike. A daily `HH:MM` cutoff covers the hourly keys of its date: with `cutoff: "14:00"`, run `2026-03-10T10` must start by 14:00 on 2026-03-10, the same as run `2026-03-10`. The cutoff is compared with the time a sensor is processed, and an hourly key's data lands after its hour ends, so with `cutoffDayOffset: 0` a daily cutoff closes the hours from the one before the cutoff hour on: under `cutoff: "14:00"`, keys `2026-03-10T13` to `2026-03-10T23` are closed with `SENSOR_DEADLINE_EXPIRED`. For hourly data under a daily cutoff, set `cutoffDayOffset` to 1 or more. An hourly `:MM` cutoff falls MM minutes after a daily key's day ends: run `2026-03-10` with `cutoff: ":15"` must start by 00:15 on 2026-03-11.

With `sla.deadline`, the cutoff may not be earlier than the SLA breach time: a pipeline keeps starting on its own until its SLA is missed, and after the cutoff it only alerts and waits for a `RERUN_REQUEST`. Validation compares the two times, each in its own time zone, for the run keys the deadline applies to (see [Deadline Evaluation](#deadline-evaluation)): the daily key for a daily `HH:MM` deadline, the hourly keys `T00` and `T23` for an hourly `:MM` one. It does so on four dates across the year: 2025-01-15, 2025-03-20, 2025-07-15 and 2025-10-29 (winter, summer, and the weeks when the US and EU clocks change on different dates). It rejects the config as `CONFIG_INVALID` when any cutoff falls before its breach; equal is accepted. This catches a cutoff that falls behind the deadline in some season, though not on every possible day. The error names the run key with the largest shortfall, both instants, and how much later the cutoff must move. In practice:

- A `deadlineDayOffset` needs a cutoff on that day or later, such as `deadline: "10:00"` with `deadlineDayOffset: 1` and `cutoff: "12:00"` with `cutoffDayOffset: 1`.
- When the cutoff and the deadline are in the same zone, an hourly `:MM` deadline under a daily cutoff needs `cutoffDayOffset: 1` or more, since key `T23` breaches at 00:MM the next day.
- When the cutoff and the deadline are in the same zone, an hourly `:MM` cutoff is late enough for any daily deadline with `deadlineDayOffset: 0`, since the daily key is closed at 00:MM the next day. With `deadlineDayOffset: 1` the deadline must be 00:MM or earlier, and a larger offset needs a daily cutoff. Hourly keys are not compared, since a daily deadline does not apply to them.
- A cutoff in another zone than the deadline must be late enough on both sides of a DST change: with `schedule.timezone: America/New_York`, `sla.timezone: UTC` and `deadline: "12:00"`, `cutoff: "07:00"` equals the breach in winter and is an hour early while New York is on daylight time, so it is rejected and `08:00` is not.

A pipeline with only `maxDuration` has no such check, since its breach time depends on when the data arrives.

A sensor processed at or after the cutoff starts nothing (the stream-router goes by the time it handles the record), for any date it names, whether or not the date has a `RUN#` row. If the date has no trigger row yet, the stream-router closes it: it writes a `FAILED_FINAL` trigger row and publishes `SENSOR_DEADLINE_EXPIRED` once, with `cutoff` (the config's `schedule.trigger.cutoff` text) and `cutoffAt` (the cutoff instant the date was closed for) in its detail and `source: stream-router`. The watchdog's sensor-trigger reconciliation does the same for a ready sensor it finds (`source: reconciliation`), at the cutoff on the date's `RUN#` row (see [Expected Run Dates](#expected-run-dates)). An excluded date, or one whose job ran (its newest job row that is not a rerun or late-data record is `success`, `fail` or `timeout`), is left alone, though a sensor naming an excluded date still publishes `PIPELINE_EXCLUDED` (see [Calendar Exclusions](#calendar-exclusions)). A date whose evaluation was released never ran, so it is closed at the cutoff too, and a `RERUN_REQUEST` can then run it. A date whose launch ran out of retries already ended `FAILED_FINAL` and is left alone. Without a sensor, the watchdog closes only run dates with a `RUN#` row (see [Expected Run Dates](#expected-run-dates)), on its next pass after the cutoff (`source: watchdog`). If the publish fails, the row is removed and the close is tried again: the stream record is redelivered up to three times, after which reconciliation closes the date while the sensor stays ready, and the watchdog retries on its next pass.

A run whose evaluation began before the cutoff and has not passed readiness by then ends at its next evaluation poll, so the alert can come up to one `evaluation.interval` after the cutoff. Its trigger row becomes `FAILED_FINAL` and it publishes one `SENSOR_DEADLINE_EXPIRED` with `source: orchestrator`; the job is not launched. A run that passed readiness before the cutoff still launches. Requested reruns and failure retries are not checked: a date with a `RERUN#` row, written before any rerun or retry starts, has had a rerun accepted. If publishing the alert keeps failing through the step's retries, the execution fails and the date ends `FAILED_FINAL` with `INFRA_FAILURE` instead. If that cannot be published either, the row stays `RUNNING`, and once its stale deadline (`staleAt`, `sfn_timeout_seconds` plus 30 minutes from the latest attempt) passes the watchdog closes it with `SFN_TIMEOUT`.

An evaluation window that ends before the cutoff releases the date: the orchestrator writes an `evaluation-released` job row, deletes the trigger row and publishes `EVALUATION_RELEASED`, which is not an alert. Evaluation starts again on the next trigger sensor write, or on the next watchdog pass while the trigger sensor still passes, until the cutoff; the date then closes with one `SENSOR_DEADLINE_EXPIRED`. Each release, restart and exhaustion cycle writes one `evaluation-released` row and publishes one `EVALUATION_RELEASED` and one `JOB_TRIGGERED`, so a pipeline whose sensor keeps passing while a rule fails produces that set on every sensor write and every watchdog pass until the cutoff. Normally one execution runs at a time; in a rare case a Task retry after a lost Lambda response can delete the lock a new evaluation has just taken, letting a second one start. A cron pipeline restarts the same way, on a sensor write or a watchdog pass: its cron time is only the start-by time. A `RERUN_REQUEST` for a released date before its cutoff is rejected with `RERUN_REJECTED` (`no run to rerun for <date>`), since there is no trigger row to reset: write the sensor again instead. A released date without a `RUN#` row whose sensor stops passing never gets a trigger row, so it gets no final alert and cannot be rerun until a passing trigger sensor, written or found by the reconciler after the cutoff, closes it. A launch that runs out of retries is not released: the date ends `FAILED_FINAL` with `RETRY_EXHAUSTED`, and only a `RERUN_REQUEST` runs it again. If publishing `RETRY_EXHAUSTED` keeps failing through the step's retries, the row stays `RUNNING` and the execution still finishes through SLA cleanup; a `RERUN_REQUEST` is rejected as a run in progress until the watchdog closes the date with `SFN_TIMEOUT` once its stale deadline (`staleAt`) passes. A status write that fails after a successful publish is retried and can send `RETRY_EXHAUSTED` again. For a rerun, an exhausted window ends the date: `VALIDATION_EXHAUSTED` and a `FAILED_FINAL` trigger row, and only a `RERUN_REQUEST` runs it again. If publishing `VALIDATION_EXHAUSTED` keeps failing through the step's retries, the execution fails and the date ends `FAILED_FINAL` with `INFRA_FAILURE`, or with `SFN_TIMEOUT` when that cannot be published either, as on the cutoff path. A retry after a publish that succeeded but whose status write failed sends the alert twice. When a release writes its `evaluation-released` row but cannot delete the lock through the step's retries, the execution fails and the row stays `RUNNING` until the watchdog closes it with `SFN_TIMEOUT`.

Once the date is closed, nothing more starts for it: investigate, then submit a `RERUN_REQUEST` to run it manually. The cutoff limits only the first start of a run date. A `RERUN_REQUEST`, manual or the late-data one written when a sensor changes after a `COMPLETED` run, still runs after the cutoff. The late-data one is written and run only before the earlier of the end of the date's [post-run watch window](../pipelines/#watch-window) and `job.maxAutoRerunAge` (default `120h`) after completion.

### Evaluation Window

The `evaluation` block controls how long and how often the pipeline checks its validation rules after the schedule activates.

```yaml
schedule:
  evaluation:
    window: 1h
    interval: 5m
```

| Field | Type | Default | Description |
|---|---|---|---|
| `window` | duration | `1h` | Maximum time to keep evaluating after activation |
| `interval` | duration | `5m` | Time between evaluation attempts within the window |

Both are Go durations in whole seconds of at least `1s` (`90s` and `2m` are accepted, `500ms` and `1500ms` are not). An unset value counts as its default. The interval may not exceed the window, and the window may allow at most 1000 evaluations (`3h` needs an interval of at least `11s`, and `2001s` with `2s` is rejected), since one execution's Step Functions history holds at most 25,000 events. The window plus the job poll window (`job.jobPollWindowSeconds`, default 3600) plus the longest [retry delay](../pipelines/#retry-budgets) the pipeline can reach (by the larger of `maxRetries` and `maxCodeRetries`, default 1: 1, 2, 4 or 8 minutes for 1 to 4 retries, 15 minutes from 5 up, nothing when both are 0) may not exceed the Step Functions execution timeout, `sfn_timeout_seconds` (default 14400, 4h); an execution that runs out of time mid-evaluation never publishes `EVALUATION_RELEASED`, and the date is closed with `SFN_TIMEOUT`. The sum is a floor, not the execution's real length: each evaluation and status poll also takes Lambda time, and failed launches and throttled calls retry, so leave headroom. A config that breaks a rule is rejected as `CONFIG_INVALID`.

If the validation rules are not satisfied within the evaluation window, the execution ends without launching the job: before the date's cutoff a first run is released (`EVALUATION_RELEASED`) and can start again, at or after it the date closes with `SENSOR_DEADLINE_EXPIRED`, and a rerun ends with `VALIDATION_EXHAUSTED` (see [Cutoff](#cutoff)).

### Sensor-Started Runs

Every run starts from a sensor write: when a trigger sensor record is written to DynamoDB, the stream-router Lambda starts the Step Functions execution for the date the record names. The cron starts nothing. Its fire is the time by which the run is expected to have started, which the watchdog checks for each expected run (see [Expected Run Dates](#expected-run-dates)). A pipeline that evaluates as soon as upstream data lands still sets a cron, at the time the data is due:

```yaml
schedule:
  cron: "0 6 * * *"
  trigger:
    key: orders-landed
    check: exists
    cutoff: "23:00"
    cutoffDayOffset: 1
  evaluation:
    window: 30m
    interval: 2m
```

The run starts whenever `orders-landed` is written before the 23:00 cutoff on the day after the run date, and a run date that has not started by 06:00 that day (the default `schedule.period: previous`) gets `SCHEDULE_MISSED`.

### Execution Granularity

Pipelines run at daily granularity by default. For sub-daily (hourly) execution, sensor data must include both `date` and `hour` fields. The framework builds a composite execution date (e.g., `2026-03-03T10`) that scopes the entire execution — trigger lock, joblog entries, SLA, and retries — to that specific hour.

Every job learns the date, derived from the composite date: `glue` and `emr` jobs receive `--par_day` (YYYYMMDD) and `--par_hour` (HH) arguments, `emr-serverless` jobs the same flags as entry point arguments, a `step-function` job gets `par_day` and `par_hour` in its execution input, a `databricks` job gets them as job parameters, and `http`, `lambda` and `airflow` jobs get the run identity, including `par_day` and `par_hour` when no body or payload is configured (see [Triggers](../triggers/)). `par_hour` is set for hourly dates only.

The granularity is determined by the sensor data, not the pipeline config. A single pipeline can process both daily and hourly executions depending on what its sensors provide.

### Cron-Based Schedules

A cron expression never starts a run: the sensor trigger does, as for any other pipeline. The cron time is the start-by time of each expected run, which the watchdog stores as `startBy` in the run's `RUN#` row (see [Expected Run Dates](#expected-run-dates)). If the job has not started by then, the watchdog publishes `SCHEDULE_MISSED` once for that date, with the start-by time in its detail. A row with no `startBy`, written by hand and left as it is because its run started or its times have passed, is checked at the start-by time the schedule gives its run date, with `schedule.period` applied. When the schedule expects no run on that date, the watchdog logs a WARN naming the pipeline and run key and skips the row. A run counts as started when the orchestrator launches its job, not when evaluation begins; a run that already finished (`COMPLETED` or `FAILED_FINAL`) is not reported.

The watchdog's reconciler covers cron pipelines as it does other sensor-triggered pipelines. It starts only the run dates that sensor rows name: a trigger sensor with no valid `date` starts nothing, and the stream-router reports it as `SENSOR_INVALID` (see [Run Date](../pipelines/#run-date)).

```yaml
schedule:
  cron: "0 8 * * *"        # the run for each date starts by 08:00 New York time the next day
  timezone: America/New_York
  trigger:
    key: upstream-complete
    check: equals
    field: status
    value: ready
    cutoff: "12:00"
    cutoffDayOffset: 1     # after the start-by
  evaluation:
    window: 2h
    interval: 10m
```

A cron that fires at most once a local day gives daily run dates, any other hourly ones (`YYYY-MM-DDThh`). With `schedule.period: current` the start-by time of a daily run date is the cron's first fire on that local day, and of an hourly one its first fire in that local hour. With `previous`, the default, it is the cron's first fire in the next period: the run for 2026-03-10 under `0 8 * * *` is due to start by 08:00 on 2026-03-11. A run date with no fire in that period is not expected: under `0 8 * * 1-5`, Saturday and Sunday with `current`, Friday and Saturday with `previous`. Under `previous` the cutoff must fall after the start-by, as with `cutoffDayOffset: 1` and a daily cron: a cutoff on the run date closes the date first (`SENSOR_DEADLINE_EXPIRED`), and a closed date gets no `SCHEDULE_MISSED`. An excluded date gets no check. `schedule.time` is for inclusion calendars only; together with `schedule.cron`, or without `schedule.include`, it rejects the config.

The expression is validated when the config loads. It must be standard five-field cron (minute, hour, day of month, month, day of week), evaluated in `schedule.timezone`. Each field takes `*`, numbers, ranges (`1-5`), steps (`*/15`, `0-30/10`), lists (`1,15`) and, for month and day of week, names (`JAN`, `MON-FRI`). Day of week runs 0 to 6 with 0 as Sunday; `7` is not accepted. `?` means the same as `*` in the day fields. `L`, `W` and `#` are not supported. A seconds or year field, a descriptor such as `@daily` or `@every 1h`, a `TZ=` prefix, or an out-of-range value like `61 8 * * *` or `0 8 * * 1,9` rejects the config, which is reported as `CONFIG_INVALID`. When both day of month and day of week are restricted, either one matching is enough, as in standard cron. On a DST change the cron follows the local clock (see [Times and DST](#times-and-dst)): a daily run date whose cron time falls in the skipped hour gets its start-by time at the end of the gap, a skipped hour has no hourly run date, and a cron time in the repeated hour is taken at its first occurrence.

Common cron patterns:

| Cron | Description |
|---|---|
| `0 8 * * *` | Daily at 08:00 |
| `0 */2 * * *` | Every 2 hours |
| `0 8 * * 1-5` | Weekdays at 08:00 |
| `30 6 1 * *` | First of month at 06:30 |

## SLA Configuration

SLAs enforce time-based constraints. Breaching an SLA emits an EventBridge event but does not cancel the pipeline. An `sla` block sets `deadline`, `maxDuration` or both; one with neither, or a `deadline` without `expectedDuration`, rejects the config as `CONFIG_INVALID`.

```yaml
sla:
  deadline: "10:00"
  expectedDuration: 30m
```

### SLA Fields

| Field | Type | Description |
|---|---|---|
| `deadline` | string | `HH:MM` (two-digit hour, `00:00` to `23:59`) for daily execution dates, `:MM` (two-digit minute) for hourly ones -- all validation rules must pass and the job must complete by this time. Any other form rejects the config as `CONFIG_INVALID` |
| `deadlineDayOffset` | int | Days after the execution date on which a daily `HH:MM` deadline falls, 0 to 7. Default 0 (the same day) |
| `expectedDuration` | duration | Expected time for the job to complete; the warning fires this long before the breach. Required with `deadline`, and must be a positive Go duration (`30m`, `1h30m`). With `maxDuration` it must be positive and below `maxDuration`. A relative SLA with no `expectedDuration` warns at 75% of `maxDuration` |
| `maxDuration` | duration | Relative SLA: the time budget from the first sensor arrival, a positive Go duration of at most `24h`; zero or negative rejects the config as `CONFIG_INVALID` |
| `overdueGrace` | duration | Time added to `expectedDuration` (or `maxDuration` without it) for the run's overdue time, a Go duration from `0s` (no grace) to `24h`. Default `30m`. Each job start stamps the sum on the date's `TRIGGER#` row as `overdueAfter`, in seconds after `startedAt`. A start whose config has no `sla` leaves the earlier value. Anything else rejects the config as `CONFIG_INVALID` |
| `timezone` | string | IANA time zone name (for example `America/New_York`) for `deadline`. Empty means `UTC`. An unknown name, or `Local`, rejects the config as `CONFIG_INVALID` |

### Deadline Day

A daily deadline falls on the execution date plus `deadlineDayOffset` days, for cron and sensor-triggered pipelines alike. Interlock never moves it on its own. A pipeline that processes date D's data on D+1 says so:

```yaml
schedule:
  trigger:
    key: upstream-complete
    check: exists
    cutoff: "12:00"
    cutoffDayOffset: 1   # a cutoff on the deadline's day or later
sla:
  deadline: "10:00"
  deadlineDayOffset: 1   # the run for 2026-03-10 is due 2026-03-11 10:00
  expectedDuration: 30m
```

With the default of 0, the run for 2026-03-10 is due 2026-03-10 10:00, so a run that finishes after 10:00 that day is an `SLA_BREACH`. A non-zero offset is rejected with an hourly `:MM` deadline (its date already names the hour) and without a `deadline`. The cutoff must then fall on the deadline's day or later (see [Cutoff](#cutoff)).

The deadline is placed on the execution date, a UTC date, at `deadline` in `sla.timezone`, so a zone east of UTC with an early deadline (for example `Asia/Tokyo` and `08:00`) needs `deadlineDayOffset: 1`, or the deadline is already past when the day starts.

### Expected Run Dates

Each expected run has a row in the control table (`<environment>-interlock-control`), which the watchdog writes from the pipeline's schedule (`schedule.cron` or `schedule.include`, with `schedule.period`, the cutoff and the SLA) at the start of every pass. Do not write these rows yourself. The start-by check, SLA scheduling and the watchdog's cutoff check act only on runs with a row.

The watchdog's cutoff check and its sensor-trigger reconciliation close a run at the `cutoffAt` of its row, and the inclusion check alerts from the row's `startBy`, so a run keeps the times it was scheduled with after a config change. A row written by hand (no `scheduledFrom`) and a date with no row take the cutoff from the config, and an include date with no row, or a row with no `startBy`, is checked from `schedule.time`. When the reconciliation or inclusion check cannot read a pipeline's rows, it logs a WARN and uses the config for every date.

| `PK` | `SK` | Attributes |
|---|---|---|
| `PIPELINE#<id>` | `RUN#<runKey>` | `startBy`, `cutoffAt`, `slaWarningAt`, `slaBreachAt`: the run's times, RFC3339 in UTC, each left out when the run has none. `scheduledFrom`: a digest of the config fields the times come from. `ttl`: 30 days after the latest of the run's key and times |

`<runKey>` is the execution date: `YYYY-MM-DD` for a cron that fires at most once a local day and for include dates, `YYYY-MM-DDThh` for any other cron. `slaWarningAt` and `slaBreachAt` are set when `sla.deadline` fits the key (`HH:MM` for a daily key, `:MM` for an hourly one). An excluded date gets no row, and the row of a date excluded later is deleted while none of its times have passed. The checks skip an excluded date's row either way.

On each pass the watchdog makes the rows from 8 days before to 7 days after the current UTC date follow the schedule:

- it creates the row of an expected run whose start-by (or cutoff, for a run with no start-by) is still ahead, through 7 days ahead. A run whose start-by (or cutoff) has passed gets no row and no checks, as for a date the watchdog was down for. A date before the pipeline was deployed gets a row when its start-by is still ahead: under `previous`, the first pass before 08:00 writes the row of the day before for `0 8 * * *`.
- it rewrites a row whose times or `scheduledFrom` differ from its expected run, as after a config change, and a row written by hand.
- it deletes a row the schedule has dropped while none of its times have passed.
- it never changes the row of a run that has started (a trigger row under either schedule ID), nor one whose times have all passed.

Before it rewrites or deletes a row, it deletes the run's Scheduler entries that the change leaves at old times (see [Deadline Evaluation](#deadline-evaluation)). When one of those deletes fails, the row is left as it was and the next pass tries again. A pipeline that fails is logged and fails the pass with `WATCHDOG_DEGRADED`, and the others are still written. The writing takes at most half of the time left in the pass; a pipeline it does not reach is written by a later pass (see [Run Reconciliation](../../architecture/watchdog/#run-reconciliation)).

A time attribute that is not RFC3339 is an error: the watchdog logs it, alerts once with `WATCHDOG_DEGRADED` (see [Unreadable RUN# Rows](../../architecture/watchdog/#unreadable-run-rows)) and runs no reconciliation for that pipeline, nor any cutoff, start-by or SLA check whose read window holds the row, until the row is fixed or deleted. A key of the other form than the deadline gets no SLA schedules and no verdict when its run ends (see [Deadline Evaluation](#deadline-evaluation)), though the watchdog still closes it at its cutoff (see [Cutoff](#cutoff)). A row inside the dates the watchdog reads whose key is not a run date stops those checks for its pipeline (for a dry run, reconciliation and the SLA check) and alerts once with `WATCHDOG_DEGRADED`, while the other pipelines are still checked.

Each pass the watchdog reads every pipeline's rows from 8 days before to 2 days after the current UTC date and schedules alerts at a row's `slaWarningAt` and `slaBreachAt` (from `sla.deadline` in the config for a row written by hand, with no `scheduledFrom`) for every row whose warning is at most 6 hours away, whose breach is still ahead, whose run has not finished and that has no SLA verdict (see [Deadline Evaluation](#deadline-evaluation)). That window covers any timezone and `deadlineDayOffset` up to 7, the most validation allows.

A run has finished when its trigger row is `COMPLETED` or `FAILED_FINAL`; the job log is read only for a date with no trigger row, where a newest result of `success`, `fail`, `timeout`, `infra-trigger-exhausted` or `validation-exhausted` counts as finished (`rerun-accepted` rows are skipped). So a retry, or a rerun of a date with no SLA verdict, keeps its alerts while its row is `RUNNING`, and a job that reported success can still get an alert due before CompleteTrigger sets `COMPLETED`, normally within one job check interval (60 seconds). If the final status cannot be recorded, or the step that ends a date after a failed launch fails after writing its job row, the row stays `RUNNING` and alerts due meanwhile go out until the watchdog closes the stale row with `SFN_TIMEOUT` (by default 4.5h after the latest attempt started). Where the cancel step ran, or a rerun starts a date that finished before its schedules were created, the watchdog has to schedule `SLA_WARNING` and `SLA_BREACH`, which it does only for a date without an SLA verdict, so one due before its next pass is not sent.

### Deadline Evaluation

The watchdog creates two one-time EventBridge Scheduler entries for each expected run date (a `RUN#` row) of a pipeline with a `deadline`, on its first pass once the date's warning is at most 6 hours away:

- **Warning**: fires at `deadline - expectedDuration`
- **Breach**: fires at `deadline`

A config with a `deadline` must also set an `expectedDuration`; a `deadline` that is not `HH:MM` or `:MM`, or an `expectedDuration` that is missing, not a Go duration, zero or negative, rejects the config when it loads, instead of leaving the pipeline with no `SLA_WARNING`, `SLA_BREACH` or `SLA_MET`. A pipeline with only `maxDuration` gets no warning or breach schedules; its relative SLA is checked by the watchdog (see below).

Before that the date has no entries in the `<environment>-interlock-sla` schedule group. The 6 hours count from the warning, so a long `expectedDuration` moves the entries earlier: with a 10:00 deadline and an `expectedDuration` of 8h (warning at 02:00), they are created from 20:00 the day before. A pass at or after the warning time creates only the breach, and one at or after the breach time neither.

Each Scheduler entry invokes the sla-monitor Lambda at the exact timestamp to publish the corresponding event, whether or not the watchdog is running by then. Entries auto-delete after firing.

The sla-monitor reads the run's state before it publishes, and an entry that fires sends nothing when:

- it is for a dry run that has not started (the date has no trigger row)
- the calendar excludes the run date
- the run has finished or the date has an SLA verdict
- the run is no longer expected: the date has no `RUN#` row and no trigger row

A run that started before its pipeline was switched to dry run is a real run and still gets its alerts. A failed read of the config, the `RUN#` row or a trigger row does not hold the alert back, although after a failed config read the finished, verdict and no longer expected checks can still stop it. A `RUN#` row with a time that does not parse logs a WARN and alerts. An entry whose time no longer matches a changed deadline still alerts (see below).

A pass that fails to create an entry is made up by the next one. `SLA_WARNING` is lost when no pass creates its entry between 6 hours before the warning and the warning itself, and `SLA_BREACH` when no pass from the same point up to the breach does: a watchdog outage, a `watchdog_schedule` slower than 6 hours, a config that stays rejected (`CONFIG_INVALID`), a dry run that has not started, Scheduler throttling, or a missing `RUN#` row. Neither the verdict when a run ends (below) nor the [cutoff](#cutoff) depends on the entries.

An entry keeps the time it was created with. A change to the SLA's `deadline`, `expectedDuration`, `timezone` or `deadlineDayOffset` changes the SLA times of each run that has not started and has a time still ahead: the next pass after the watchdog's cached configs expire (5 minutes) deletes the run's entries, rewrites its row and creates the entries again at the new times, by the rules above. A warning that already fired is sent again if its new time is still ahead. Removing `sla` deletes the entries of those runs and their rows lose their SLA times. A run that has started keeps its row and its entries, and its entries are created at the times on that row, also when the change came before they existed and when `sla` is gone from the config. The `deadline` and `timezone` an alert shows are the config's when its entry was created, and none when `sla` was removed by then. The names are `<pipeline>-cron-<runKey>-sla-warning` and `-sla-breach`, with `stream` in place of `cron` for a pipeline with `schedule.include`.

When the pipeline job completes (or all retries are exhausted), the state machine cancels any unfired Scheduler entries. `SLA_MET` is published only when the run ends before the breach time and completed. The breach time is the `slaBreachAt` on the run's `RUN#` row, so a run is judged by the SLA it was scheduled with after a change to `deadline`, `expectedDuration`, `timezone` or `deadlineDayOffset`, and also when a rerun starts after such a change. Every execution reaches the cancel step. One started after `sla` was removed has empty SLA fields in its input, and the step reads the row before it deletes anything: a row with SLA times gets its entries deleted and its verdict, a row that cannot be read gets its entries deleted and a WARN, and a pipeline that never had an SLA costs one sla-monitor invoke and one `RUN#` read per execution, with no Scheduler call and no event. A relative SLA is not on the row, so an execution started after `maxDuration` was removed gets no verdict. Every execution invokes the sla-monitor when it ends, and the same function takes the Scheduler's alert invokes, so size `lambda_concurrency.sla_monitor` (default 5) for the executions that end at the same time: a throttled cancel step retries for about 3 minutes and then ends with no verdict, and a throttled alert is retried by Lambda and arrives late. A row with no SLA times gets no verdict. For a date with no row, a row written by hand (no `scheduledFrom`) or a row that cannot be read, the step computes the breach from the deadline the execution started with and the current `deadlineDayOffset`. A relative SLA is judged by its `maxDuration` and the first sensor arrival, row or not. A failed `RUN#` read fails the step, which Step Functions retries up to 3 times before it ends the run without a verdict; the entries are deleted before the read, or after it for an execution without an SLA. The state machine passes the cancel step how its own run ended, because late data or drift handled in the seconds between the run's completion and the cancel step can start a rerun that has already set the trigger row `RUNNING`; when CompleteTrigger itself failed, the step passes nothing and the trigger row must be `COMPLETED`. A run that did not complete (it ended `FAILED_FINAL` or its final status could not be recorded), or whose trigger row could not be read, gets no `SLA_MET`; `SLA_BREACH` is still published when the breach time has passed. Besides the cancel step's verdict, a run whose final status could not be recorded keeps its SLA alerts while its row is `RUNNING` (see [Expected Run Dates](#expected-run-dates)). A date that fails before its breach time gets its failure alert (`RETRY_EXHAUSTED`, `JOB_FAILED` and the like) and neither `SLA_MET` nor `SLA_BREACH`, because the cancel step removes the breach schedule.

A date is judged by the first run that yields a verdict. The cancel step records the `SLA_MET` or `SLA_BREACH` it published as `slaVerdict` on the date's trigger row, and the cancel step of a later rerun (late data, drift or manual) publishes neither, whenever it ends. The rerun shows as `RERUN_ACCEPTED` and `JOB_COMPLETED` (after `LATE_DATA_ARRIVAL` or `POST_RUN_DRIFT` when one started it). A first run that failed before the breach time has no verdict, so its rerun is judged. A first run that ends after its breach schedule fired keeps both `SLA_BREACH` events, the scheduled one and the verdict. The verdict also ends the date's other SLA alerts: while a rerun runs, the watchdog creates no Scheduler entries for the date, and an entry that fires anyway (one a watchdog pass created just before the verdict was recorded) publishes nothing.

A run date of the other form than the deadline (a daily date under an hourly `:MM` deadline, or an hourly date under a daily `HH:MM` one) has no deadline to be judged by: it gets no schedules, and neither `SLA_MET` nor `SLA_BREACH` when its run ends unless it has a relative SLA.

The deadline is a wall-clock time in `sla.timezone` (or UTC if not set), placed on DST days as [Times and DST](#times-and-dst) describes.

### Relative SLA

With `maxDuration`, the SLA counts from the date's first sensor arrival instead of a wall-clock deadline. The arrival is recorded when the stream-router or the watchdog's sensor-trigger reconciliation first attempts to start a run for the date, so for a run the watchdog started (a recovered trigger) it is the time of that start. A start that fails keeps the arrival, and a later start of the same date, such as a retry of that failed start or a restart after a released evaluation, does not move it. The watchdog checks it on each pass, and each alert goes out unless a run of the date succeeded by the breach time: the trigger row's `firstCompletedAt` (the first successful completion) is at or before it. A success after the warning time and before the breach sends no warning. A date whose run failed, is still running or never started gets both:

- **Warning**: `RELATIVE_SLA_WARNING` once at first sensor arrival + `maxDuration` - `expectedDuration` (75% of `maxDuration` without `expectedDuration`)
- **Breach**: `RELATIVE_SLA_BREACH` once at first sensor arrival + `maxDuration`

A pass that first sees a date after its breach time publishes only the breach. `expectedDuration` must be below `maxDuration`, or the config is rejected.

The watchdog checks every run date with a first sensor arrival, daily or hourly, from 8 days before to 2 days after the current UTC date. A date outside that window gets no relative SLA alerts. Nothing is sent once a date's breach time is more than 24 hours past: a rerun started later than that gets no relative SLA alert, and a breach the watchdog could not send by then (it was down, say) is lost. A rerun keeps the date's first arrival and its `firstCompletedAt`, so a rerun after a success in time gets no relative SLA alert, and a date whose first run failed gets `RELATIVE_SLA_BREACH` at the breach time whether or not a rerun is running. The verdict at the end of a run does not depend on these limits. Keep `expectedDuration` above the watchdog interval (5 minutes by default), or a pass may land after the breach and send only `RELATIVE_SLA_BREACH`.

The relative SLA creates no Scheduler entries: with both `deadline` and `maxDuration` (and a `RUN#` row), a run that has not finished gets `SLA_WARNING`/`SLA_BREACH` from its deadline schedules, and a date with no success by the relative breach time gets `RELATIVE_SLA_WARNING`/`RELATIVE_SLA_BREACH` from the watchdog. For any run with `maxDuration` and a first sensor arrival, the `SLA_MET` or `SLA_BREACH` verdict at the end of the run is judged against the relative breach time, so a relative-only run that finishes late gets both `RELATIVE_SLA_BREACH` and a final `SLA_BREACH`.

### EventBridge SLA Events

SLA events are published to the custom EventBridge bus. You can create rules to route these events to SNS, Lambda, or any other EventBridge target.

| Event | When |
|---|---|
| `SLA_WARNING` | Warning time reached and the run has not finished: it has not started yet or is still running. Not sent at or after the breach time, nor for a rerun of a date with an SLA verdict |
| `SLA_BREACH` | Breach time reached and the run has not finished, whether or not it started, unless it is a rerun of a date with an SLA verdict; also the verdict when a date's first judged run ends after the breach time |
| `SLA_MET` | Run ended before the breach time and completed |

Example event:

```json
{
  "source": "interlock",
  "detail-type": "SLA_BREACH",
  "detail": {
    "pipelineId": "gold-revenue",
    "scheduleId": "cron",
    "date": "2026-03-01",
    "message": "pipeline gold-revenue: SLA_BREACH",
    "timestamp": "2026-03-02T10:00:01.204Z",
    "detail": {
      "status": "RUNNING",
      "source": "schedule",
      "breachAt": "2026-03-02T10:00:00Z",
      "deadline": "10:00",
      "timezone": "UTC"
    },
    "criticality": "high",
    "summary": "HIGH gold-revenue SLA_BREACH 2026-03-01 key=gold-revenue#2026-03-01#SLA_BREACH",
    "problemKey": "gold-revenue#2026-03-01#SLA_BREACH"
  }
}
```

The inner `detail` also carries an `actionHint`, a short hint for the reader. `status` is the trigger row's status, or `not started` when the date has none. `scheduleId` is `cron` for a pipeline that sets `schedule.cron`, such as the example on the [Pipelines](../pipelines/) page, and `stream` for one with `schedule.include`.

The event's details (deadline, time zone, breach time) are listed under [Event Sink](../../reference/alerting/#event-sink).

## Calendar Exclusions

Pipelines can be excluded from running on weekends, specific dates or the dates of shared calendars with `schedule.exclude`.

```yaml
schedule:
  timezone: America/New_York
  exclude:
    weekends: true
    dates:
      - "2026-12-25"
      - "2026-01-01"
    calendars: [company-shutdown]
```

| Field | Type | Description |
|---|---|---|
| `weekends` | bool | Exclude Saturdays and Sundays |
| `dates` | list | Excluded dates, `YYYY-MM-DD` |
| `calendars` | list | Names of shared calendars in the [mapping file](../mapping/); every date they list is excluded |

Exclusions apply to the run date (its date part for an hourly `YYYY-MM-DDThh` date), never to the day the work happens. The run date is the one the sensor's `date` names (see [Run Date](../pipelines/#run-date)), whatever `schedule.timezone` says. A trigger sensor write that passes its condition and names an excluded run date starts nothing and publishes `PIPELINE_EXCLUDED` for that date, in dry run too, and is not handled as late data; the watchdog's sensor-trigger reconciliation skips the date with no event. So a T+1 pipeline with `2026-12-25` excluded starts nothing from the sensor written on `2026-12-26` that names `2026-12-25`, and runs `2026-12-24` from the sensor written on `2026-12-25`; to skip the run that lands on a holiday, exclude the date before it. Reruns, failure retries and the post-run drift rerun of an excluded date publish `PIPELINE_EXCLUDED`. The SLA warning and breach (a schedule made before its date was excluded included), the relative SLA, and the start-by, inclusion-calendar, cutoff and post-run sensor checks skip it with no event. A calendar lists dates (`"2026-12-25"`) and inclusive ranges (`{from: "2026-12-24", to: "2027-01-02"}`), and several pipelines can name the same one, so a shutdown is set once. A config that names a calendar the mapping row does not have is rejected as `CONFIG_INVALID` (`schedule.exclude.calendars names unknown calendar "<name>"`) and does not run, rather than running through dates it meant to skip. So is every config that names a calendar while the mapping row does not decode (`mapping row unreadable: <error>`); configs that name none keep running. A change to the mapping row, or its removal, reaches the stream-router instance that handles the row's stream record at once; other warm stream-router instances, the orchestrator and the watchdog pick it up when their config cache next loads, within 5 minutes. The sla-monitor reads the row for each SLA warning or breach of a pipeline that names a calendar, and still sends the alert when the row cannot be read or a calendar does not resolve. Calendars are kept in the [mapping file](../mapping/), and `terraform plan` fails when a pipeline names a calendar the file does not have.
