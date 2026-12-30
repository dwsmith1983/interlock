---
title: AWS Architecture
weight: 2
description: 4 DynamoDB tables, 6 Lambda functions, Step Functions, EventBridge, and Terraform module.
---

Interlock runs as a fully serverless, event-driven system on AWS. External processes push sensor data into DynamoDB. DynamoDB Streams trigger a routing Lambda that starts Step Function executions. The orchestrator and SLA monitor Lambdas handle the pipeline lifecycle within the state machine. A watchdog Lambda runs independently on a schedule to detect silent failures.

## High-Level Flow

```
External processes ──→ DynamoDB control table (SENSOR# writes)
                              │
                       DynamoDB Stream
                              │
                              ↓
                    stream-router Lambda ──→ Step Functions execution
                                                     │
                                               Sequential flow:
                                               Evaluate → Trigger
                                                     │
                                               Poll job status
                                                     │
                                               CompleteTrigger
                                                     │
                                               SLA Cleanup → Done

EventBridge schedule ──→ watchdog Lambda ──→ DynamoDB (keys and the live index)
                                           ──→ EventBridge Scheduler (SLA entries)
                                           ──→ EventBridge (publish alerts)

EventBridge Scheduler ──→ sla-monitor Lambda ──→ EventBridge (SLA_WARNING, SLA_BREACH)

EventBridge rules ──→ event-sink Lambda ──→ events table (all events)
                  ──→ SQS alert queue ──→ alert-dispatcher Lambda ──→ Slack
```

## DynamoDB Tables

Interlock uses four DynamoDB tables, each with a composite primary key (`PK`, `SK`) and pay-per-request billing:

### Control Table

The primary state table. Stores pipeline configs, sensor data, trigger locks, and evaluation state.

| Entity | PK | SK | Purpose |
|---|---|---|---|
| Pipeline config | `PIPELINE#{id}` | `CONFIG` | YAML config stored as JSON in `config`, with `live = CONFIG`; the config cache does not load a row without it (see [Live Index](#live-index)) |
| Sensor data | `PIPELINE#{id}` | `SENSOR#{key}` | External sensor writes |
| Trigger lock | `PIPELINE#{id}` | `TRIGGER#{schedule}#{date}` | Dedup lock for executions; `startedAt` and `completedAt` mark the job's latest launch and successful completion, `firstCompletedAt` is the time of the date's first success, written once and kept across reruns, and `overdueAfter` is the seconds after `startedAt` by which the job should end, written at each job start whose config has `sla`, kept when a start has none, and read by the overdue check; `launching` names the run that last launched a `glue` or `emr` job, so a retried attempt of that run does not launch it again; `slaVerdict` is the first `SLA_MET` or `SLA_BREACH` the cancel step published for the date, after which a rerun gets no verdict; `live = RUNNING` while the status is `RUNNING` and no `live` otherwise (see [Live Index](#live-index)) |
| Expected run date | `PIPELINE#{id}` | `RUN#{runKey}` | Written by the watchdog from the pipeline's schedule (see [Expected Run Dates](../../configuration/schedules/#expected-run-dates)), and drives the SLA schedules, start-by and cutoff checks |
| Rerun request | `PIPELINE#{id}` | `RERUN_REQUEST#{schedule}#{date}` | Written by the user (`manual`) or by Interlock (`late-data`, `data-drift`); the stream-router acts on it |
| Dry-run marker | `PIPELINE#{id}` | `DRY_RUN#{schedule}#{date}` | Written by the stream-router when a [dry-run](../../guides/dry-run/) pipeline would have triggered; holds `triggeredAt`; `ttl` 7 days after it is written |
| Invalid-config marker | `PIPELINE#{id}` (the rejected row's PK) | `CONFIG_INVALID#{hash}` | Written by the watchdog when it reports `CONFIG_INVALID`, so a broken config version is reported once a day; `ttl` 24 hours after it is written |
| Invalid-sensor marker | `PIPELINE#{id}` | `SENSOR_INVALID#{ruleKey}#{missing-date or bad-date or bad-hour}` | Written by the stream-router when it reports `SENSOR_INVALID`, so a defect of one rule key's sensors is reported once a day; `ttl` 24 hours after it is written. A failed publish deletes it again |
| Open problem | `PIPELINE#{id}` | `PROBLEM#{date}#{eventType}` | Written by the publisher, before the event, the first time it publishes `MANUAL_RERUN_REQUIRED`, `SCHEDULE_MISSED`, `IRREGULAR_SCHEDULE_MISSED`, `SENSOR_DEADLINE_EXPIRED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SLA_BREACH`, `RELATIVE_SLA_BREACH`, `RUN_OVERDUE`, `SFN_TIMEOUT`, `INFRA_FAILURE` or `JOB_OUTCOME_UNKNOWN` for a pipeline and date whose level's reminder is not `none` (a mapping row that cannot be read counts as `critical`). Holds `schedule`, `firstSeen` and `lastSent` (RFC3339 UTC), `count` (1, the first alert) and, for a manual rerun, the trigger row's `completedAt` it was raised for, and `live = PROBLEM` (see [Live Index](#live-index)). A later event of the same problem keeps the row as it is, except that a `MANUAL_RERUN_REQUIRED` raised for a later `completedAt` (a rerun's completion) replaces it with a fresh row. One raised for an earlier `completedAt`, such as a late delivery to the event-sink, keeps the row. A failed write logs a warning and the event is still published, marked `problem: true`, and the event-sink opens the row when it writes the event (see [event-sink](#event-sink)). Each [reminder](../../reference/alerting/#reminders) the watchdog sends sets `lastSent` to its time and adds 1 to `count`, while `firstSeen` is still the one it read. `stoppedAt` is set while a breaker row stops its reminders. No `ttl`; the watchdog deletes the row once its problem clears (see [Clearing Open Problems](../watchdog/#clearing-open-problems)) |
| Reminder breaker | `PIPELINE#{id}` | `STOP_REMINDERS#{date}#{eventType}` | Written by hand to stop one open problem's reminders; optional `by`, `why` and `ttl`. The watchdog deletes it when its problem clears; one that matched no open problem stays until deleted or expired and stops a later problem with the same key (see [Stopping Reminders](../../guides/stopping-reminders/)) |
| Mapping | `INTERLOCK#MAPPING` | `MAPPING` | One row, written by Terraform from the operations [mapping file](../../configuration/mapping/) after its plan-time checks: attribute `mapping` is a JSON string with `calendars` (each calendar name to its dates, `"YYYY-MM-DD"` or `{"from": ..., "to": ...}`, inclusive), `pipelines` (each pipeline's criticality) and `levels` (each level's reminder, defaults filled in). The Lambdas do not check it, so a row written by hand skips those checks. Configs name calendars in `schedule.exclude.calendars`; the config cache reads the row on each load. When the row is written or deleted, the stream-router instance that receives its stream record reloads at once, while other stream-router instances, the orchestrator and the watchdog reload within 5 minutes. The sla-monitor reads it for each SLA alert of a pipeline that names a calendar. Every publisher also reads it, cached for 5 minutes, for the `criticality` on each event. No row means no calendars, every event `critical`, and every open problem reminding on every watchdog pass |

#### Live Index

The control table has one global secondary index, `live`, keyed by the string attribute `live` alone and projecting every attribute. It is sparse: it holds only the rows that carry `live`. Every `CONFIG` row carries `live = CONFIG`, and the stream-router, orchestrator and watchdog load configs with one Query of that value, filtered to `SK = CONFIG`, so the read stays the same size however many sensor, trigger and run rows the table collects. The config cache does not load a `CONFIG` row written without `live = CONFIG`, so its pipeline is not triggered or watched; an execution already running finishes, since the orchestrator, the sla-monitor and the post-run baseline read the config by key (GetItem). On each write of such a row the stream-router logs a warning and publishes `CONFIG_INVALID` naming its pipeline (see [Watchdog Events](../../reference/alerting/#watchdog-events)). The index is eventually consistent: the reload right after the stream-router invalidates the cache can read the index before it holds the new row, so a config change can take up to 5 minutes, the cache lifetime, to load. Each write to a row on the index also writes the index.

A trigger row carries `live = RUNNING` while its status is `RUNNING`: every Interlock write that sets a trigger status sets `live` with it, and any other status removes it. The watchdog finds running rows with one Query of `live = RUNNING`, filtered to `status = RUNNING`, so the read grows with the runs in progress, not with the trigger history, which is kept forever. A `RUNNING` row written by hand without `live` is not on the index, so the watchdog never closes it. Since the index can lag the table, the watchdog reads a stale row again by key before it alerts.

A `PROBLEM#` row carries `live = PROBLEM` from the write that opens it until the watchdog deletes it, and the updates that record a reminder or a stop keep it. The open problems check reads them with one Query of `live = PROBLEM`, filtered to `PROBLEM#` sort keys, so the read grows with the open problems. The problem rows come from the index, which can lag the table for a short moment, so a pass can miss a problem opened just before it or see one deleted just before it; the reminder, stop and delete writes apply only while the row's `firstSeen` is the one read, so a deleted row is never written back. Breaker rows are written by hand and are not on the index: for each pipeline with an open problem the check reads its `STOP_REMINDERS#` rows with one consistent Query of the pipeline's key, and a pipeline without one is not read. A `PROBLEM#` row written by hand without `live` is not seen by the check. With this, the watchdog runs no Scan, and its role has no `dynamodb:Scan`.

Interlock's own bookkeeping rows expire: the `SENSOR#` rows it writes (the alert markers `schedule-missed-check#`, `irregular-missed-check#`, `postrun-check#` (also the stream-router's post-run arrival marker), `relative-sla-warning-check#`, `relative-sla-breach-check#` and `manual-rerun-alert-<reason>#`, plus `first-sensor-arrival#{date}`, the dry run's `dry-run-first-sensor-arrival#{date}` and `postrun-baseline#{date}`) and the `late-data` and `data-drift` rerun requests carry a `ttl` 31 days after their latest write. That is the longest post-run watch window (720h, counted from `completedAt`, during which the baseline is read) plus a day. Seeding one rule's entry into an existing baseline row keeps that row's `ttl`. Sensor rows and rerun requests the user writes, `CONFIG`, `TRIGGER#`, `RUN#`, `PROBLEM#` and the mapping row get no `ttl` from Interlock.

DynamoDB Streams are enabled with `NEW_IMAGE` view type. The stream-router Lambda processes sensor writes and config changes from this stream.

### Job Log Table

Append-only log of job execution events. Each record represents a lifecycle event for a triggered job.

| Entity | PK | SK | Purpose |
|---|---|---|---|
| Job event | `PIPELINE#{id}` | `JOB#{schedule}#{date}#{timestamp}` | One row per event, its kind in `event`; `runId` names the run it belongs to |

`timestamp` is the write time in epoch milliseconds. The `event` values are `success`, `fail` and `timeout` (written by the job, by CheckJob after polling, or by the orchestrator for a `lambda` job), `infra-trigger-failure` and `infra-trigger-exhausted` (a job that could not be started, and the end of those retries), `validation-exhausted` and `evaluation-released` (the evaluation window closed), and `rerun-accepted`. Rows written by Interlock carry a `ttl` 30 days after they are written.

DynamoDB Streams are enabled. The stream-router publishes `JOB_COMPLETED`, `JOB_FAILED`, `JOB_CANCELLED` and `JOB_OUTCOME_UNKNOWN` from `JOB#` records; retries are started by the run's CompleteTrigger.

### Rerun Table

Tracks retry attempts for failed job executions.

| Entity | PK | SK | Purpose |
|---|---|---|---|
| Rerun record | `PIPELINE#{id}` | `RERUN#{schedule}#{date}#{attempt}` | An accepted `RERUN_REQUEST`; `attempt` is the number of `RERUN#` rows the date already had, and `reason` is the request's |
| Retry record | `PIPELINE#{id}` | `RERUN#{schedule}#{date}#{execution}` | A failure retry started by CompleteTrigger, keyed by the retry's execution name; `reason` is `job-fail-retry` |

Both carry a `ttl` 30 days after they are written. The rerun budgets count these rows by `reason`: `job.maxManualReruns` the rows of the request's reason, `job.maxDriftReruns` the `late-data` and `data-drift` rows. Failure retries are counted from the execution name, not from this table.

### Events Table

Centralized log of all EventBridge events. The event-sink Lambda writes every event to this table. Used by dashboards and audit queries.

| Entity | PK | SK | Purpose |
|---|---|---|---|
| Event | `PIPELINE#{id}` | `{tsMillis}#{eventType}#{hash}` | Event record with its details, see [Event Sink](../../reference/alerting/#event-sink) |
| Thread | `PIPELINE#{id}` | `THREAD#{schedule}#{date}`, or `THREADDAY#{YYYY-MM-DD}` (UTC) for `CONFIG_INVALID` and `SENSOR_INVALID` | Slack thread storage for alert-dispatcher; `INFRA_ALARM` has none |

GSI1 (`eventType` → `timestamp`) enables querying all events of a specific type across pipelines.

All four tables have TTL enabled on a `ttl` attribute for automatic cleanup of expired records.

## Lambda Functions

### stream-router

Processes DynamoDB Stream events from the control and joblog tables. Routes records by SK prefix:

| SK Prefix | Action |
|---|---|
| `SENSOR#` | Evaluate trigger condition; if matched, read the run date from the row's `date` and `hour` (a row with no valid run date starts nothing and publishes `SENSOR_INVALID`, once a day per rule key and defect); if not excluded, acquire trigger lock and start Step Function execution. For a `COMPLETED` date inside its post-run watch window (from the `completedAt` complete-trigger records), the write is late data: `LATE_DATA_ARRIVAL`, and a `late-data` rerun request while `job.maxAutoRerunAge` (default `120h`) has not passed since `completedAt` and `job.maxDriftReruns` is not spent, or, once either is, `MANUAL_RERUN_REQUIRED` (once per completion); after the window only `MANUAL_RERUN_REQUIRED`, blocked by `postRun.watchWindow` |
| `CONFIG`, `MAPPING` | Invalidate the config cache and the mapping cache, also when the row is deleted; warn and publish `CONFIG_INVALID` when a written `CONFIG` row has no `live = CONFIG` |
| `JOB#` | On success: publish `JOB_COMPLETED`. On fail/timeout: publish `JOB_FAILED`, `JOB_CANCELLED` for category `CANCELLED`, or `JOB_OUTCOME_UNKNOWN` for category `OUTCOME_UNKNOWN` (retries belong to the run's CompleteTrigger, which retries neither). Dry-run pipelines, for a date that has not started: publish what a retry would do |
| `RERUN_REQUEST#` | Check the calendar, the rerun budget, a `RUNNING` date and the circuit breaker (a `late-data` or `data-drift` request over `job.maxDriftReruns` for a `COMPLETED` date whose last run succeeded publishes `MANUAL_RERUN_REQUIRED` rather than `RERUN_REJECTED`); on acceptance, reset the trigger lock, write the rerun row and start the execution, then delete the post-run baseline and record `rerun-accepted` and `RERUN_ACCEPTED`. If the start fails, the rerun row is deleted and the date's earlier status restored, so no budget is spent and a stream retry (up to 3, then the dead-letter queue) can start it; a row that cannot be deleted still counts against the budget. A failed restore, a crash between the reset and the start, or a retry that finds the finished execution of a start that reported an error leaves the date `RUNNING` until the watchdog's stale-trigger check closes it with `SFN_TIMEOUT` (stale deadline `staleAt`: `sfn_timeout_seconds` plus 30 minutes from the latest attempt, 4h30m by default). Dry-run pipelines, for a date that has not started: publish what a rerun would do |
| `SENSOR#` (post-run) | If sensor matches a `postRun.rules[].key` and names no valid run date: publish `SENSOR_INVALID` for that rule key, as for a trigger sensor, and nothing else. If trigger is COMPLETED: first record the arrival as `SENSOR#postrun-check#{date}` (`arrived`, for the date the write resolves to, when the key is the rule's own key or its key with that date or hour) unless a marker is already there, before any rerun request; a failed write fails the record, so the stream retries it before anything else is done. Then, inside the date's post-run watch window (from `completedAt`), compare against baseline, publish drift/pass/fail events, and on drift publish `POST_RUN_DRIFT` and request a rerun while `job.maxAutoRerunAge` has not passed and `job.maxDriftReruns` is not spent, or publish `MANUAL_RERUN_REQUIRED` once either is; after the window, drift from the baseline publishes only `MANUAL_RERUN_REQUIRED`, and the baseline is never seeded or rewritten. If trigger is RUNNING: the write is not compared; the baseline is captured when the run completes, and later writes are compared with it |

The stream-router maintains a config cache to avoid redundant DynamoDB reads. Pipeline configs are parsed and validated at load time (`ValidatePipelineConfig`): a bad `CONFIG` row is skipped and logged as a warning (the watchdog also publishes `CONFIG_INVALID`), and every other pipeline keeps running.

Trigger lock acquisition uses conditional writes to prevent duplicate executions for the same pipeline/schedule/date. A trigger row never carries `ttl`, so DynamoDB never deletes it. While it is `RUNNING` it holds a stale deadline, `staleAt`, computed from the `SFN_TIMEOUT_SECONDS` environment variable plus a 30-minute buffer (default: 4h30m) from the latest attempt; the watchdog closes a row past it. Terminal trigger statuses (`COMPLETED`, `FAILED_FINAL`) have `staleAt` removed, and records persist indefinitely.

Event source mappings from both control and joblog streams use batch size 10, bisect-on-error, max 3 retries, and SQS dead-letter queues for poison records.

A record fails, and the stream retries it, when a write that heals a date or the publish of an event a person acts on fails: the `late-data` and `data-drift` rerun requests, `LATE_DATA_ARRIVAL`, `POST_RUN_DRIFT`, `POST_RUN_FAILED`, `MANUAL_RERUN_REQUIRED` and `RERUN_REJECTED`, and the reads of the late-data check. None of these comes after a start in the same record, so a retry can repeat an event but never starts a run twice. A record that keeps failing repeats what its earlier tries published, such as `LATE_DATA_ARRIVAL`, `POST_RUN_DRIFT` or `MANUAL_RERUN_REQUIRED`, up to four times (the first try and 3 retries) before it goes to the stream DLQ, whose alarm fires. The later records of its batch are tried again with it and can repeat their events too. A publish that fails after a start (`JOB_TRIGGERED`, `RERUN_ACCEPTED`) is logged, and so is one of an informational event (`PIPELINE_EXCLUDED`, `POST_RUN_PASSED`, `POST_RUN_BASELINE_CAPTURED`, the `DRY_RUN_*` events).

### orchestrator

Multi-mode dispatcher invoked by Step Functions. Each invocation specifies a `mode` field:

| Mode | Purpose |
|---|---|
| `evaluate` | Load config and sensor data, evaluate validation rules, publish `VALIDATION_PASSED` if all pass |
| `trigger` | Build trigger config from `job` section, execute trigger (Glue, EMR, HTTP, etc.), return run ID: the job API's run ID for polled types, otherwise the Step Functions execution name. A `glue` or `emr` launch that may have started, or an attempt that finds its own run's `launching` mark, writes an `OUTCOME_UNKNOWN` fail row and returns the execution name instead of an error, so the Trigger state does not launch again. An attempt that finds the run's row already written returns the execution name without writing a second one, and a failed read of that row is returned as an error for the Trigger state to retry |
| `check-job` | Query joblog table for the newest `success`, `fail` or `timeout` row of this run's `runId` (rows of earlier runs are ignored); otherwise poll the job API. Return the event, or empty (still running). Propagates `FailureCategory` to the joblog when a polled failure is detected |
| `validation-exhausted` | When the evaluation window closes: before the cutoff, release a first run (`evaluation-released` row, trigger row deleted, `EVALUATION_RELEASED`, status `released`); for a rerun, publish `VALIDATION_EXHAUSTED` and set `FAILED_FINAL` (`exhausted`); at or after the cutoff, publish `SENSOR_DEADLINE_EXPIRED` and set `FAILED_FINAL` (`cutoff`) |
| `trigger-exhausted` | After the Trigger state's retries run out: write an `infra-trigger-exhausted` joblog row, publish `RETRY_EXHAUSTED` and set the trigger row `FAILED_FINAL` (status `exhausted`). A row already `COMPLETED` or `FAILED_FINAL` is left alone |
| `infra-failure` | After a failed `evaluate`, `validation-exhausted` or `check-job` step: publish `INFRA_FAILURE` and set a `RUNNING` trigger row `FAILED_FINAL`. A missing or finished row, or one a later execution holds because this one released its lock, is left alone |
| `job-running-long` | Publish `JOB_RUNNING_LONG` once when the job poll window passes, with no joblog row |
| `complete-trigger` | On success set the trigger to `COMPLETED`. On fail/timeout start the next attempt (`status: retrying`), which waits in its own execution, while `maxRetries` lasts, else set `FAILED_FINAL` and publish `RETRY_EXHAUSTED` (`PIPELINE_EXCLUDED` for an excluded date, `INFRA_FAILURE` when the next execution cannot start) |

Supported trigger types: `http`, `airflow`, `glue`, `emr`, `emr-serverless`, `step-function`, `databricks`, `lambda`.

**Secrets Manager**: when `TRIGGER_SECRETS_ARN` is set, the orchestrator reads that secret's `INTERLOCK_` variables into its environment at cold start (see [Setting `INTERLOCK_` values](../../configuration/triggers/#setting-interlock_-values)). The module conditionally grants `secretsmanager:GetSecretValue` on that secret to the orchestrator role.

### sla-monitor

Publishes the SLA alerts. The watchdog creates the one-time EventBridge Scheduler entries (warning and breach) for each `RUN#` date, at most 6 hours before its warning; sla-monitor is invoked:

| When | Action |
|---|---|
| A Scheduler entry fires | Publishes `SLA_WARNING` or `SLA_BREACH`, unless the run has finished (the trigger row is `COMPLETED` or `FAILED_FINAL`; without a trigger row, the date's newest job result decides). Entries auto-delete after firing. |
| The run ends without starting a retry (state machine, every execution) | Cancels unfired Scheduler entries, then reads the run's `RUN#` row (GetItem, strongly consistent) for the breach time of an absolute SLA. For an input with no SLA (empty `sla` fields) it reads the row first and cancels the entries only when the row has SLA times or cannot be read; a row with no SLA times needs no Scheduler call and gets no verdict. Publishes `SLA_MET` if the run completed before the breach time (by the `status` the state machine passes for its own run, or the trigger row's when it passes none), and `SLA_BREACH` once the breach time has passed, then records it as `slaVerdict` on the trigger row (UpdateItem, only when the row exists and has none). A date whose row already has a verdict gets none. |

**Error handling**: each schedule retries the invoke for up to an hour, then sends the alert to the SLA schedule DLQ. Scheduler invokes the function asynchronously, and an alert the function fails on every try goes to the same queue through its on-failure destination. See [Undelivered SLA Alerts](../../deployment/terraform/#undelivered-sla-alerts).


### watchdog

Invoked by an EventBridge scheduled rule (default: every 5 minutes). Runs eleven independent checks in a table-driven loop:

1. **Stale triggers** -- reads the `RUNNING` `TRIGGER#` rows from the [live index](#live-index) and, for each whose stale deadline (`staleAt`) has passed and that is still stale when read again by key, publishes `SFN_TIMEOUT` and then sets status to `FAILED_FINAL` only if the row is still `RUNNING` with the `staleAt` it read; a failed publish leaves the row `RUNNING`, so the next pass retries.
2. **Overdue runs** -- reads the `RUNNING` `TRIGGER#` rows from the [live index](#live-index) and, for each past its `startedAt` + `overdueAfter` and still so when read again by key, publishes `RUN_OVERDUE` once per start when no SLA watches its run (its date has an SLA verdict, or it has neither a breach time nor `sla.maxDuration`), with a `run-overdue#<date>` marker written after the publish.
3. **Missed schedules** -- for each `RUN#` date of a cron pipeline whose start-by time (the cron time) has passed, checks the trigger row for the job-started mark. Publishes `SCHEDULE_MISSED` once per date when the job has not started.
4. **Missed inclusion schedules** -- checks pipelines with inclusion calendar config for missing triggers on scheduled dates, dated up to 8 days before the current date in `schedule.timezone` and at most the 3 most recent. Publishes `IRREGULAR_SCHEDULE_MISSED` once per date, deduplicated by a marker written only after a successful publish, so a failed publish is retried on the next pass.
5. **Sensor-trigger reconciliation** -- re-evaluates trigger conditions for sensor-triggered pipelines, cron ones included. Self-heals missed triggers caused by silent completion-write failures. Past the date's `schedule.trigger.cutoff` it starts nothing and closes the date with `FAILED_FINAL` and one `SENSOR_DEADLINE_EXPIRED`.
6. **SLA scheduling** -- proactively creates EventBridge Scheduler entries for each expected run date (`RUN#<runKey>` row, which the watchdog writes from the schedule at the start of each pass) of a pipeline with an `sla.deadline` once its warning is at most 6 hours away, ensuring warnings and breaches fire even when data never arrives. A pipeline with no `RUN#` rows gets none, and neither does a date whose run has finished or that has an SLA verdict.
7. **Cutoffs** -- for each expected run date (`RUN#` row) whose `schedule.trigger.cutoff` passed with no trigger row, writes `FAILED_FINAL` and publishes `SENSOR_DEADLINE_EXPIRED` once.
8. **Missing post-run sensors** -- for pipelines with `postRun` rules, queries the trigger rows from 8 days before the current UTC date through 2 days after it (daily and hourly keys) and, for each `COMPLETED` date that is not calendar-excluded, checks whether a post-run sensor has arrived within the `sensorTimeout` grace period, counted from the trigger row's `completedAt`. A date whose deadline passed more than 24 hours ago is skipped. Publishes `POST_RUN_SENSOR_MISSING` once per date, deduplicated by a marker the watchdog writes only after a successful publish, so a failed publish is retried on the next pass. A date whose post-run sensor the stream-router recorded as arrived has the same marker and is skipped.
9. **Relative SLA** -- for pipelines with `maxDuration` SLA config, checks each run date (daily or hourly) with a first sensor arrival, from 8 days before to 2 days after the current UTC date. Publishes `RELATIVE_SLA_WARNING` once at first sensor arrival + `maxDuration` - `expectedDuration` (75% of `maxDuration` without `expectedDuration`), then `RELATIVE_SLA_BREACH` once at arrival + `maxDuration`, each unless a run of the date succeeded by the breach time (the trigger row's `firstCompletedAt` at or before it), so failed, running and not started dates alert. Each is deduplicated per date by a marker written only after a successful publish, so a failed publish is retried on the next pass. Nothing is sent once the breach time is more than 24 hours past, so a date whose breach was not published by then (a watchdog outage that long, say) never gets its `RELATIVE_SLA_BREACH`.
10. **Invalid configs** -- publishes `CONFIG_INVALID` for each `CONFIG` row the config cache rejected, once per broken config version and day, at most 20 per pass.
11. **Open problems** -- reads the `PROBLEM#` rows from the [live index](#live-index) and the breaker rows of their pipelines, reloads the configs and the mapping row, then deletes each `PROBLEM#` row whose problem has cleared (see [Clearing Open Problems](../watchdog/#clearing-open-problems)) and repeats each one still open as `ALERT_REMINDER` at its level's interval, unless a breaker row stopped its reminders.

A dry-run pipeline is skipped by every check except stale triggers, overdue runs, invalid configs, open problems, SLA scheduling, relative SLA and post-run sensors. Overdue runs and the last three act only on a date [that has started](../../guides/dry-run/#switching-a-live-pipeline-to-dry-run).

If any check fails, the watchdog publishes a `WATCHDOG_DEGRADED` event whose message lists the failed checks, and returns an aggregate error. A `RUN#` row that cannot be read fails no check: it gets one `WATCHDOG_DEGRADED` for its pipeline and an open problem (see [Unreadable RUN# Rows](../watchdog/#unreadable-run-rows)). Individual check failures do not prevent the remaining checks from running.

See [Watchdog](../watchdog) for the full algorithm.

### event-sink

Receives EventBridge events via a rule that matches all `source: "interlock"` events. Writes each event to the events table with the pipeline ID as PK and a composite `{tsMillis}#{eventType}#{hash}` as SK, where `hash` is taken from the event's content, and keeps the event's details in the `detail` map. TTL is set based on `EVENTS_TTL_DAYS` (default: 90). For an event marked `problem: true` of a type that opens a problem, with a pipeline and a valid run date, it then opens the `PROBLEM#` row in the control table unless one is open already, so a row the publisher could not write is opened on delivery. A failed row write fails the invocation. A marked event without a pipeline or a valid run date logs a warning and opens no row.

**Error handling**: EventBridge invokes the function asynchronously. An event that fails every try, or exceeds the maximum event age, goes to the event-sink DLQ through the function's on-failure destination. Retries and the maximum event age stay at Lambda's defaults (2 retries, 6 hours). See [Unwritten Events](../../deployment/terraform/#unwritten-events). An event EventBridge could not hand to the function, from either of its two rules, goes to the event-sink delivery DLQ: after up to an hour of retries for a retryable error such as throttling, at once for an error such as a missing permission. See [Undelivered Events](../../deployment/terraform/#undelivered-events).

### alert-dispatcher

Processes messages from the SQS alert queue. Formats pipeline events into Slack Block Kit messages and posts them using the Slack Bot API (`chat.postMessage`).

**Threading**: an `INFRA_ALARM` posts in the channel without a thread, and no thread record is read or saved for it. For any other alert, looks up its thread record in the events table. The key is `THREAD#{scheduleId}#{date}` for an alert with a run date and `THREADDAY#{YYYY-MM-DD}` for `CONFIG_INVALID` and `SENSOR_INVALID`, where the day is the UTC day of the SQS `SentTimestamp` (the same on every redelivery). If the record holds a thread in the configured channel, replies in it. A reply in a day thread sets `reply_broadcast`, so it also shows in the channel. Otherwise, posts a new message and saves its timestamp and channel over any earlier record.

**Secrets Manager**: when `SLACK_SECRET_ARN` is set, the Slack bot token is read from Secrets Manager at cold start instead of the `SLACK_BOT_TOKEN` environment variable. The module conditionally grants `secretsmanager:GetSecretValue` to the alert-dispatcher role.

**Error handling**: a failed message is returned as a batch item failure. Before that, the dispatcher calls `ChangeMessageVisibility` to set how long SQS hides it: the try's doubling wait (60 to 900 seconds), or Slack's `Retry-After` (up to 3600 seconds) if that is longer, plus jitter. The try number is the message's `ApproximateReceiveCount`. If that call fails, the queue's visibility timeout (180 seconds) applies. After 10 tries SQS moves the message to the alert DLQ (see [Delivery retries](../../reference/alerting/#alert-dispatcher-slack)). Thread lookup/save errors are logged but don't fail the message delivery.

## Step Functions State Machine

The state machine orchestrates the pipeline lifecycle as a sequential flow. A global `TimeoutSeconds` (configurable via the `sfn_timeout_seconds` Terraform variable, default 4h) caps the entire execution time as a hard safety bound. SLA monitoring is handled by EventBridge Scheduler rather than a parallel branch.

### State Flow

```
CheckRetryBackoff
  → (retry) RetryBackoff → InitEvalLoop
  → (any other run) InitEvalLoop

InitEvalLoop → Evaluate → IsReady
  → (passed) Trigger → HasTriggerResult
      → InitJobPollLoop → WaitForJob → CheckJob → IsJobDone
          → (terminal) CompleteTrigger → IsRetrying
              → (retrying) Done
              → SetRunStatus → CancelSLASchedules → Done
          → (running) CheckJobPollAlerted
              → (not alerted) IncrementJobPollElapsed → CheckJobPollWindow
                  → (window remaining) WaitForJob (loop)
                  → (window passed) JobRunningLong → MarkJobPollAlerted → NextJobPollInterval
              → (alerted) NextJobPollInterval
                  → DoubleJobPollInterval or CapJobPollInterval (or keep at 900 s or more) → WaitForJob (loop)
  → (not ready) WaitInterval → IncrementElapsed → CheckWindowExhausted
      → (window remaining) Evaluate (loop)
      → (window exhausted) ValidationExhausted (release, end or cutoff) → Done
  → (cutoff) ValidationExhausted → Done

Evaluate, ValidationExhausted or CheckJob fails after its retries
  → RecordInfraFailure → InfraFailure
```

### Retry Backoff (2 states)

1. **CheckRetryBackoff**: if `retryDelaySeconds` is above 0 (a retry after a job failure), go to RetryBackoff; otherwise InitEvalLoop
2. **RetryBackoff**: wait `retryDelaySeconds` (60 doubling per retry, at most 900), then InitEvalLoop

### Evaluation Loop (7 states)

1. **InitEvalLoop** — initialize elapsed-seconds counter
2. **Evaluate** — invoke orchestrator with `mode=evaluate`
3. **IsReady**: if `passed`, go to Trigger; if `cutoff` (the cutoff passed and the date is not a rerun), go to ValidationExhausted, which sets `FAILED_FINAL` and publishes `SENSOR_DEADLINE_EXPIRED`; otherwise WaitInterval
4. **WaitInterval** — configurable delay between evaluation attempts
5. **IncrementElapsed** — track total elapsed time via `States.MathAdd`
6. **CheckWindowExhausted** — if elapsed >= window, go to ValidationExhausted
7. **ValidationExhausted**: end the execution without SLA cleanup, since no job ran. Before the cutoff, a first run is released (`evaluation-released` joblog row, trigger row deleted, `EVALUATION_RELEASED`), so a later sensor write or watchdog pass can start it again and its SLA schedules still fire. For a rerun it publishes `VALIDATION_EXHAUSTED` and sets `FAILED_FINAL`, and sla-monitor suppresses the unfired SLA schedules because the run is finished. At or after the cutoff it publishes `SENSOR_DEADLINE_EXPIRED` and then sets `FAILED_FINAL`

### Trigger and Job Polling (17 states)

1. **Trigger**: invoke orchestrator with `mode=trigger`. A job that could not be started is retried up to `trigger_max_attempts` times after the first attempt (default 3, so four attempts, waiting 30s, 60s and 120s between them)
2. **HasTriggerResult**: if a job was triggered, poll for completion; otherwise go to FailValidationExhausted
3. **TriggerRetryExhausted**: after the Trigger retries run out, invoke orchestrator with `mode=trigger-exhausted` (records the failure, publishes `RETRY_EXHAUSTED` and sets the trigger row `FAILED_FINAL`; a `RERUN_REQUEST` runs the date again), then go to SetRunStatusFailedFinal, also when it fails through its retries
4. **InitJobPollLoop**: start the elapsed counter at 0 and the poll interval at `jobCheckIntervalSeconds`
5. **WaitForJob**: wait the current poll interval
6. **CheckJob**: invoke orchestrator with `mode=check-job`
7. **IsJobDone**: route on terminal events (success/fail/timeout) or keep polling
8. **CheckJobPollAlerted**: once `JOB_RUNNING_LONG` was sent, go to NextJobPollInterval; otherwise IncrementJobPollElapsed
9. **IncrementJobPollElapsed**: track total job polling time via `States.MathAdd`
10. **CheckJobPollWindow**: if elapsed >= `jobPollWindowSeconds`, go to JobRunningLong; otherwise WaitForJob
11. **JobRunningLong**: invoke orchestrator with `mode=job-running-long`, which publishes `JOB_RUNNING_LONG`. Its Catch also goes on to MarkJobPollAlerted
12. **MarkJobPollAlerted**: record `alerted: true`, so the alert goes out once per run
13. **NextJobPollInterval**: keep an interval of 900 s or more, cap one of 450 s or more at 900 (CapJobPollInterval), double the rest (DoubleJobPollInterval)
14. **DoubleJobPollInterval** and **CapJobPollInterval**: set the next interval, then WaitForJob
15. **CompleteTrigger**: invoke orchestrator with `mode=complete-trigger`, passing the run ID and execution name; it sets the terminal status or starts the next attempt. If it still fails after its retries, go to CancelSLAOnCompleteTriggerFailure
16. **IsRetrying**: if CompleteTrigger started a retry, finish without cancelling the SLA (the retry owns it); otherwise go to SetRunStatus

### SLA Cleanup (4 states)

Every execution that ends without starting a retry runs the cleanup. The input always carries `config.sla`, with empty fields when the config has none, and the sla-monitor then judges the run by its `RUN#` row alone.

1. **SetRunStatus**: copy CompleteTrigger's status (`COMPLETED` or `FAILED_FINAL`) to `runStatus`, then CancelSLASchedules
2. **SetRunStatusFailedFinal**: set `runStatus` to `FAILED_FINAL` after TriggerRetryExhausted, then CancelSLASchedules
3. **CancelSLASchedules**: invoke sla-monitor to delete Scheduler entries and record final SLA outcome. It passes `runStatus` as `status`, and `SLA_MET` needs `COMPLETED` there, whatever the trigger row says: a rerun accepted between the run's completion and this step has already set the row `RUNNING`
4. **CancelSLAOnCompleteTriggerFailure**: best-effort SLA cancellation, then CompleteTriggerFailed. It passes no `status`, so the trigger row decides

### Infrastructure Failures (1 state)

1. **RecordInfraFailure**: after Evaluate, ValidationExhausted or CheckJob fails, invoke orchestrator with `mode=infra-failure` (publishes `INFRA_FAILURE` and sets the trigger row `FAILED_FINAL`; a `RERUN_REQUEST` runs the date again), then go to InfraFailure. It skips the SLA cleanup: sla-monitor suppresses the unfired SLA schedules because the run is finished. If it fails itself, the row stays `RUNNING` and the watchdog closes it with `SFN_TIMEOUT` once its stale deadline passes

### Terminal States (4 states)

1. **InfraFailure** — Fail state for unrecoverable infrastructure errors
2. **FailValidationExhausted**: Fail state when Trigger returned no result
3. **CompleteTriggerFailed**: Fail state when CompleteTrigger failed after its retries; the trigger row may still be `RUNNING`
4. **Done**: Succeed state

### Error Handling

Every Task state includes Retry and Catch blocks:

- **Throttle Retry**: `IntervalSeconds: 2`, `MaxAttempts: 7`, `BackoffRate: 2`, `MaxDelaySeconds: 60` (waits of 2, 4, 8, 16, 32, 60 and 60 seconds) for `Lambda.TooManyRequestsException`, first on every Task state and counted apart from the retries below, so a throttled orchestrator call on Trigger uses none of `trigger_max_attempts`. Its 182 seconds outlast the orchestrator's 120-second timeout. The delays are not randomised, since random ones could total less than that timeout, so executions throttled at the same moment retry together
- **Default Retry**: `IntervalSeconds: 2`, `MaxAttempts: 3`, `BackoffRate: 2` for Lambda service errors and errors the function returns (`States.TaskFailed`)
- **Trigger Retry**: `IntervalSeconds: 30`, `MaxAttempts: trigger_max_attempts` (default 3), `BackoffRate: 2`: failures to start the job (e.g., Glue concurrency limits, a `lambda` job that could not be invoked) get a longer retry budget. `MaxAttempts` counts retries, so the default allows four attempts. A job that started and then failed is not retried here: CompleteTrigger applies `job.maxRetries`
- **Catch**: unrecoverable errors in Evaluate, ValidationExhausted and CheckJob route to `RecordInfraFailure`, then `InfraFailure` (Fail state). Trigger exhaustion routes through `SetRunStatusFailedFinal` to `CancelSLASchedules` for graceful SLA cleanup before termination.

### ARN Substitution

The ASL template at `deploy/statemachine.asl.json` uses substitution variables resolved by Terraform's `templatefile()`:

- `${orchestrator_arn}` — orchestrator Lambda ARN
- `${sla_monitor_arn}` — SLA monitor Lambda ARN
- `${sfn_timeout_seconds}` — global execution timeout (default 14400 / 4h)
- `${trigger_max_attempts}`: trigger infrastructure retries after the first attempt (default 3)

## CloudWatch Alarms

The Terraform module creates CloudWatch alarms across six categories to monitor infrastructure health:

| Category | Alarms | Metric | Threshold |
|---|---|---|---|
| Lambda errors | 6 (one per function) | `Errors` | `>= 1` per 5-minute period |
| SFN failures | 1 (pipeline state machine) | `ExecutionsFailed` | `>= 1` per 5-minute period |
| DLQ depth | 6 (control, joblog, alert, event-sink, event-sink delivery and SLA schedule queues) | `ApproximateNumberOfMessagesVisible` | `>= 1` |
| Stream iterator age | 1 (stream-router, covers the control and joblog streams) | `IteratorAge` | `>= 300,000ms` (5 min) |
| Alert rule delivery | 3 (`alert_events`, `alert_bad_run_row` and `cw_alarm_alert` rules to the alert queue), plus one per level rule of `alert_sns_topic_arns` | `FailedInvocations` | `>= 1` per 5-minute period |
| Watchdog heartbeat | 1 (watchdog function, fires when it stops running) | `Invocations` | `< 1` per 5-minute period for `watchdog_heartbeat_minutes` (default 15); no data counts as breaching |

Four composite alarms, `{env}-interlock-component-<component>` for `stream`, `execution`, `watchdog` and `alerting`, group the alarms that clear by themselves, so one fault notifies once. The DLQ depth alarms and the sla-monitor and event-sink `Errors` alarms notify alone.

Alarm state changes are reshaped into `INFRA_ALARM` events via EventBridge input transformers. Every state change of every alarm goes to event-sink; only a change to `ALARM` of a composite or of an alarm that notifies alone goes to the alert queue and alert-dispatcher. The same alarms notify the `critical` topics of `alert_sns_topic_arns` on `ALARM`, when set.

See [Alerting](../../reference/alerting/#cloudwatch-alarms) for details on the event flow and consumer patterns.

## EventBridge

A custom event bus (`{environment}-interlock-events`) receives all framework events. Four of the six functions publish to it: stream-router, orchestrator, sla-monitor and watchdog have `events:PutEvents` on the bus through their role policies. The bus has no resource policy. The event-sink and alert-dispatcher read events, and the module gives their roles no `events:PutEvents`.

The watchdog Lambda is invoked by a scheduled rule on the default event bus (EventBridge scheduled rules require the default bus).

Consumers create rules on the custom bus to route events to their targets. Example rule pattern:

```json
{
  "source": ["interlock"],
  "detail-type": ["SLA_BREACH", "SCHEDULE_MISSED"]
}
```

EventBridge provides native filtering, fan-out to multiple targets, and cross-account delivery without framework changes.

## IAM

Each Lambda function has its own IAM role with least-privilege policies:

| Function | DynamoDB | EventBridge | Other |
|---|---|---|---|
| stream-router | Read/write control, joblog, rerun + stream access | PutEvents | `states:StartExecution`, SQS SendMessage (DLQs) |
| orchestrator | Read/write control, joblog, rerun | PutEvents | `states:StartExecution` (failure retries), conditional trigger permissions (Glue, EMR, etc.) |
| sla-monitor | Read control, joblog; `PutItem` (`PROBLEM#` rows) and `UpdateItem` (`slaVerdict` on `TRIGGER#` rows) in control only | PutEvents | `scheduler:CreateSchedule`, `scheduler:DeleteSchedule`, `scheduler:GetSchedule`, `iam:PassRole` on the Scheduler role, SQS SendMessage (SLA schedule DLQ) |
| watchdog | Read control, joblog (no Scan); write and delete in control only | PutEvents | `states:StartExecution` (reconciliation), `scheduler:CreateSchedule`, `scheduler:DeleteSchedule` (SLA schedules), `iam:PassRole` on the Scheduler role |
| event-sink | Write events table | -- | SQS SendMessage (its DLQ) |
| alert-dispatcher | Read/write events table (thread storage) | -- | SQS ReceiveMessage/DeleteMessage/GetQueueAttributes/ChangeMessageVisibility, conditional `secretsmanager:GetSecretValue` |

Trigger permissions for the orchestrator are opt-in: each AWS job type has an `enable_*_trigger` flag and an ARN list that scopes it (`enable_glue_trigger` with `glue_job_arns`, `enable_emr_trigger` with `emr_cluster_arns`, and so on). A flag set with an empty list fails the plan.

With `kms_key` set, every Lambda role also gets `kms:Decrypt` and `kms:GenerateDataKey` on that key.

## Terraform Module

The entire infrastructure deploys as a reusable Terraform module. No framework code needs to live in the user's repository -- only pipeline config YAML files.

### Module Structure

```
deploy/
├── statemachine.asl.json    # Step Functions ASL definition
├── build.sh                 # Lambda build script (Go → zip)
└── terraform/
    ├── main.tf              # Terraform and provider version requirements (no provider block)
    ├── dynamodb.tf          # 4 tables (control, joblog, rerun, events)
    ├── lambda.tf            # 6 functions, IAM, DLQs, event source mappings
    ├── stepfunctions.tf     # State machine + execution role
    ├── eventbridge.tf       # Custom bus, watchdog schedule, event-sink, alert and alarm rules, sns-<level> rules and their SNS targets, event-sink delivery DLQ
    ├── alerting.tf          # SQS alert queue, its DLQ and the alert-dispatcher mapping
    ├── cloudwatch.tf        # CloudWatch alarms
    ├── scheduler.tf         # SLA schedule group, Scheduler role, schedule permissions
    ├── config_loader.tf     # Pipeline YAML loading, mapping file checks and the mapping row
    ├── variables.tf         # Input variables
    ├── outputs.tf           # Table names and ARNs, bus, state machine, schedule group, sla-monitor ARN
    ├── modules/
    │   ├── pipeline/        # One team-owned pipeline's CONFIG row, written from the team's own Terraform
    │   └── pipeline-checks/ # The checks a pipeline file must pass, shared by config_loader.tf and modules/pipeline
    └── tests/               # terraform test suites (*.tftest.hcl)
```

### Key Variables

| Variable | Description | Default |
|---|---|---|
| `environment` | Environment prefix for all resource names | -- (required) |
| `dist_path` | Path to Lambda zip files | -- (required) |
| `pipelines_path` | Directory of pipeline YAML files, each named after its `pipeline.id` | -- (required) |
| `mapping_file` | The [mapping file](../../configuration/mapping/): calendars, criticality levels, reminders; required once there are pipelines | `""` |
| `lambda_memory_size` | Memory (MB) for stream-router, orchestrator, sla-monitor and watchdog; event-sink and alert-dispatcher stay at 128 | `128` |
| `log_retention_days` | CloudWatch log retention | `30` |
| `watchdog_schedule` | EventBridge schedule expression | `rate(5 minutes)` |
| `watchdog_heartbeat_minutes` | Minutes without a watchdog run before the heartbeat alarm fires; at least twice a `rate()` interval | `15` |
| `enable_glue_trigger` | Add Glue + CloudWatch Logs RCA permissions to orchestrator; needs `glue_job_arns` | `false` |
| `enable_emr_trigger` | Add EMR permissions to orchestrator; needs `emr_cluster_arns` | `false` |
| `enable_emr_serverless_trigger` | Add EMR Serverless permissions; needs `emr_serverless_app_arns` and `emr_serverless_execution_role_arns` | `false` |
| `enable_sfn_trigger` | Add Step Functions permissions; needs `sfn_trigger_arns` | `false` |
| `enable_lambda_trigger` | Add Lambda invoke permissions; needs `lambda_trigger_arns` | `false` |
| `deletion_protection` | Deletion protection on all four tables; set to `false` and apply before `terraform destroy` | `true` |

Each `*_arns` list must be non-empty when its flag is `true`, or the plan fails. The full list, with Slack, encryption and concurrency settings, is in [Module Variables](../../deployment/terraform/#module-variables).

### Deployment

Build the Lambda binaries, then use the module from your own Terraform configuration, which also configures the AWS provider (the module declares none):

```bash
# Build Lambda binaries
./deploy/build.sh
```

```hcl
provider "aws" {
  region = "us-east-1"
}

module "interlock" {
  source = "path/to/interlock/deploy/terraform"

  environment    = "prod"
  dist_path      = "path/to/interlock/deploy/dist"
  pipelines_path = "${path.module}/pipelines"
  mapping_file   = "${path.module}/mapping.yaml"
}
```

```bash
terraform init
terraform apply
```

`config_loader.tf` reads the pipeline files in `pipelines_path` and writes each to the control table as a `CONFIG` record, then checks `mapping_file` and writes it as the mapping row. See [Terraform](../../deployment/terraform/) for the full steps.
