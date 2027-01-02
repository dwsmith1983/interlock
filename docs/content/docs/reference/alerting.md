---
title: Alerting
weight: 1
description: EventBridge-based event publishing, detail types, and consumer patterns.
---

Interlock publishes all lifecycle and alert events to a custom EventBridge event bus. The framework includes two built-in consumers: an **event-sink** Lambda that logs all events to a DynamoDB events table, and an **alert-dispatcher** Lambda that delivers Slack notifications with message threading. You can also create custom rules to route events to SNS, SQS, Lambda, CloudWatch Logs, or any other EventBridge target.

## EventBridge Event Bus

The Terraform module creates a custom event bus named `{environment}-interlock-events`. Four of the six Lambda functions publish events to this bus using `events:PutEvents`: stream-router, orchestrator, sla-monitor and watchdog. Only their roles hold that permission, through their role policies; the bus has no resource policy.

The bus name is available as a Terraform output:

```hcl
output "event_bus_name" {
  value = module.interlock.event_bus_name
}

output "event_bus_arn" {
  value = module.interlock.event_bus_arn
}
```

## Detail Types

Each event is published with a `detail-type` field that classifies the event. Use these values in EventBridge rule patterns for filtering and routing.

The event-sink records every event in the events table. The module's alert rule sends every type below to the alert queue (Slack) except `VALIDATION_PASSED`, `EVALUATION_RELEASED`, `JOB_TRIGGERED`, `POST_RUN_PASSED`, `POST_RUN_BASELINE_CAPTURED` and `WATCHDOG_DEGRADED`, which are recorded only. A `WATCHDOG_DEGRADED` with `kind: bad-run-row` goes to Slack through a rule of its own, `{environment}-interlock-alert-bad-run-row`. `INFRA_ALARM` reaches both through its own rules (see [CloudWatch Alarms](#cloudwatch-alarms)). Problem events also go to the SNS topics of their level (see [Paging by Criticality](#paging-by-criticality)).

### SLA Events

`SLA_WARNING` and `SLA_BREACH` are published by the **watchdog**, on its first pass at or after each time, so up to one watchdog interval late. The **sla-monitor** Lambda records a date's verdict, `SLA_MET` or `SLA_BREACH`, in the SLA cleanup step of the Step Functions state machine, and publishes `SLA_MET`. A date the watchdog does not cover (no `RUN#` row, a date a calendar excludes, or a breach more than 24 hours past that was never sent) gets no `SLA_BREACH` event, only the verdict the cleanup step records on its trigger row.

| Detail Type | Meaning | When |
|---|---|---|
| `SLA_WARNING` | SLA warning threshold reached | Once per `RUN#` date (from 8 days before to 2 days after the current UTC date), on the first watchdog pass at or after the row's `slaWarningAt` (the config's warning for a row written by hand) and before the breach, unless a run of the date succeeded by the breach time (its trigger row's `firstCompletedAt` is at or before it). A success after the warning time and before the breach sends no warning, and a date whose run failed, is still running or never started gets it. Detail carries `status` (the trigger row's, or `not started`), `source` (`watchdog`), `actionHint` (`no run of this date has succeeded yet, check it before the breach time`), `breachAt`, and `deadline` and `timezone` when the config has `sla.deadline` |
| `SLA_BREACH` | SLA deadline exceeded | Once per `RUN#` date, on the first watchdog pass at or after the row's `slaBreachAt`, up to 24 hours after it, unless a run of the date succeeded by then, by the same rule: a failed, running or never started date gets it, and a success before the breach followed by a rerun that runs past it sends none. A breach not sent within those 24 hours is never sent. Detail carries the same fields, with `actionHint` `no run of this date succeeded by the breach time`. A run that ends after its breach time gets the `SLA_BREACH` verdict on its trigger row from the cancel step, which publishes no `SLA_BREACH`. The problem it opens reminds until a run of the date succeeds or the next run reaches its start-by, and a failed final run does not end the reminders (see [Reminders](#reminders)) |
| `SLA_MET` | Run completed before its SLA breach time | Published when the run ends before the breach time, only if the run completed (by the outcome the state machine passes for its own run, so a rerun that already set the trigger row `RUNNING` does not withhold it; by the trigger row being `COMPLETED` when CompleteTrigger failed); a run that did not complete (it ended `FAILED_FINAL` or its final status could not be recorded) gets none, and a failed trigger row read fails the step, which Step Functions retries. A run date of the other form than `sla.deadline` (a daily date under `:MM`, or an hourly one under `HH:MM`) gets neither `SLA_MET` nor `SLA_BREACH`, unless it has a relative SLA. A date that fails before its breach time gets its failure alert (`RETRY_EXHAUSTED`, `JOB_FAILED` and the like), no `SLA_MET`, and the watchdog's `SLA_BREACH` at the breach time. The cancel step records one verdict per date, `SLA_MET` or `SLA_BREACH`, from the first run that yields one, as `slaVerdict` on its trigger row, and publishes it only when it is `SLA_MET`. The cancel step of a later rerun (late data, drift or manual) records and publishes nothing, even one that ends after the breach time. A first run that yields no verdict (it failed before the breach time) leaves its rerun to be judged |

### Lifecycle Events

Published by the **orchestrator** and **stream-router** Lambdas during the pipeline lifecycle. The **watchdog** publishes some of them too: `SFN_TIMEOUT`, `POST_RUN_SENSOR_MISSING`, `SENSOR_DEADLINE_EXPIRED`, and `JOB_TRIGGERED` when its reconciliation restarts a released date.

| Detail Type | Meaning | When |
|---|---|---|
| `VALIDATION_PASSED` | All validation rules passed | Readiness evaluation succeeds, before trigger |
| `VALIDATION_EXHAUSTED` | Evaluation window closed without passing, and the date ends | The window closed for a rerun. The trigger row becomes `FAILED_FINAL`, so this is the date's final alert; only a `RERUN_REQUEST` runs it again |
| `EVALUATION_RELEASED` | Evaluation window closed before the cutoff, and the date can start again | A first run's window closed before its cutoff: the trigger row is deleted and an `evaluation-released` job row written, so the next trigger sensor write or watchdog pass starts evaluation again. Detail carries `cutoff`, `cutoffAt` and `source: orchestrator`. Not an alert: it is recorded in the events table but is not on the alert rule |
| `JOB_TRIGGERED` | Pipeline job was triggered | Trigger fired successfully: the stream-router started an execution, the orchestrator launched the job, or the watchdog's reconciliation restarted a date whose evaluation was released (`source: reconciliation`) |
| `JOB_COMPLETED` | Triggered job completed successfully | The stream-router sees a `success` job log row (written by the job, by CheckJob after polling, or by the orchestrator for `lambda`), with the same gates as `JOB_FAILED` |
| `JOB_FAILED` | Triggered job failed | The stream-router sees a `fail` or `timeout` job log row: one the job wrote, one CheckJob wrote after polling a failure, or the `fail` row the orchestrator writes when a `lambda` function returns an error. Only new rows for a date with a trigger row are reported. Detail carries `event`, `error` (cut to 2 KB), `runId` and, when set, `category`. A row with category `CANCELLED` publishes `JOB_CANCELLED` instead, and one with category `OUTCOME_UNKNOWN` publishes `JOB_OUTCOME_UNKNOWN` |
| `JOB_CANCELLED` | Triggered job was cancelled, and the date ends without a retry | As `JOB_FAILED`, for a row with category `CANCELLED`: Glue `STOPPED`, an EMR step `CANCELLED`, EMR Serverless `CANCELLED`, Step Functions `ABORTED`, Databricks `CANCELED`, or an `http` job that wrote that category (see [Status Polling](../../configuration/triggers/#status-polling)). CompleteTrigger sets `FAILED_FINAL` whatever `maxRetries` and `maxCodeRetries` allow, with no `RETRY_EXHAUSTED`, so this is the date's final alert; a `RERUN_REQUEST` runs it again. The state does not say who cancelled the job, and neither does the message: `job cancelled for <pipeline>, not retried`, for EMR `job cancelled for <pipeline> (by an operator, or by EMR after another step failed or the cluster ended), not retried`, and for EMR Serverless `job for <pipeline> cancelled by an operator, or ended by EMR Serverless at its execution timeout, not retried`, then `: <error>` when the row has one. Detail as `JOB_FAILED`. Sent once to Slack and to the SNS topics of its level; it opens no problem, so it has no reminders |
| `JOB_OUTCOME_UNKNOWN` | Triggered job may or may not have run, and the date ends without a retry | As `JOB_FAILED`, for a row with category `OUTCOME_UNKNOWN`: a `lambda` function still running at the end of the orchestrator's wait, or a `glue` or `emr` launch whose result is unknown (see [Glue](../../configuration/triggers/#glue)). CompleteTrigger sets `FAILED_FINAL` with no retry and no `RETRY_EXHAUSTED`, since a second launch could run the job twice. Message: `job outcome unknown for <pipeline>, not retried: check whether the job ran, then rerun the date or stop the reminders`, then `: <error>` when the row has one. Detail as `JOB_FAILED`. Sent to Slack and to the SNS topics of its level, and it opens a problem that reminds (see [Reminders](#reminders)). The problem clears only when a run of the date completes: a job that did succeed keeps reminding until a `RERUN_REQUEST` completes, a `STOP_REMINDERS#` row stops it or the next run reaches its start-by, and a late `success` row for the same run sends `JOB_COMPLETED` but does not clear it |
| `JOB_RUNNING_LONG` | Triggered job is still running when its poll window passes | Once per run, when `job.jobPollWindowSeconds` passes with no result for the run. Interlock keeps polling, the wait doubling up to 900 seconds, and the job's own result ends the run. The job is not relaunched. Message: `job for <pipeline> still running after its <N>s poll window; Interlock keeps polling and takes its result`. Detail carries `runId` and `pollWindowSeconds`. Slack only, no reminders. A failed publish is retried by the state, then polling goes on without it |
| `RETRY_EXHAUSTED` | All retry attempts consumed | Job failed `maxRetries` (or `maxCodeRetries` for permanent failures) times without success, or the job could not be launched within the Trigger state's `trigger_max_attempts` retries, or the orchestrator stayed throttled through that state's throttle retries (the message carries the last error, cut to 1 KB). The trigger row becomes `FAILED_FINAL`, so this is the date's final alert; nothing starts the date again on its own, and a `RERUN_REQUEST` runs it. If the step that publishes it after a failed launch (`TriggerRetryExhausted`) is itself throttled through its retries, or its publish keeps failing through them, no alert is sent, the row stays `RUNNING` and the execution still finishes through SLA cleanup; a `RERUN_REQUEST` is rejected as a run in progress until the watchdog closes the date with `SFN_TIMEOUT` once its stale deadline (`staleAt`) passes. A status write that fails after a successful publish is retried and can send `RETRY_EXHAUSTED` again. |
| `INFRA_FAILURE` | Unrecoverable infrastructure error | An execution failed in Evaluate, ValidationExhausted or CheckJob (a crash, throttling that outlasted the state's retries, or a ValidationExhausted store or publish error that did): the trigger row becomes `FAILED_FINAL`, so this is the date's final alert, and only a `RERUN_REQUEST` runs it again. The message ends in the Step Functions error and its cause (cut to 1 KB; for a failed Lambda call a JSON object with the `errorMessage`). The cause can name AWS identifiers (account ID, role, table or key ARNs), so whoever can read the alerts sees them; it holds no credentials. Detail carries `source: orchestrator`, the same `error` and `cause`, and an `actionHint`: a job that had been launched may still be running, so check it before requesting the rerun. If the event cannot be published or the status cannot be written through the retries of `RecordInfraFailure`, the row stays `RUNNING` until the watchdog's `SFN_TIMEOUT`; a status write that fails after a successful publish is retried and can send `INFRA_FAILURE` again. Also published when a failure retry's execution cannot start (`FAILED_FINAL`, detail `execution` and `error`) |
| `SFN_TIMEOUT` | Step Functions execution timed out | Global `TimeoutSeconds` exceeded (configurable via `sfn_timeout_seconds` Terraform variable); the watchdog publishes it once the trigger row's `staleAt` passes, with `staleAt` in the detail, and closes the row `FAILED_FINAL` only after the publish succeeds, so a failed publish is retried on the next pass |
| `DATA_DRIFT` | Reserved | Defined and on the alert rule, but nothing publishes it; post-run drift is `POST_RUN_DRIFT` |
| `POST_RUN_DRIFT` | Post-run sensor changed after completion | Sensor value drifted from baseline after job completed, inside the [watch window](../../configuration/pipelines/#watch-window), while a rerun can follow: until `job.maxAutoRerunAge` (default `120h`) has passed since completion and while `job.maxDriftReruns` (default 2) lasts, with a `data-drift` rerun request. Past the age, or with the budget spent, drift publishes `MANUAL_RERUN_REQUIRED` instead, since with no rerun the baseline stays as it is and every later write would repeat it |
| `POST_RUN_FAILED` | Post-run rules failed | A post-run sensor arrived inside the watch window, did not drift, and the `postRun.rules` failed |
| `POST_RUN_PASSED` | Post-run rules passed | As `POST_RUN_FAILED`, when the rules pass. Not an alert |
| `POST_RUN_BASELINE_CAPTURED` | Post-run baseline written | A successful run's sensor values were captured as the drift baseline. Not an alert |
| `POST_RUN_SENSOR_MISSING` | No post-run sensor data received | On the first watchdog pass after the trigger row's `completedAt` plus `sensorTimeout`, no post-run sensor has arrived for the date. A sensor has arrived once the stream-router has handled a write of a post-run rule's sensor whose data names the date (`date`, and `hour` for an hourly run) while the trigger row was `COMPLETED`, under its own key or its key with that date or hour; a write while the row was `RUNNING` records nothing. The date then has the `arrived` marker, so a later rerun of that date gets no `POST_RUN_SENSOR_MISSING`. Every completed run date, daily or hourly, from 8 days before the current UTC date through 2 days after it is checked; the event's `date` is the trigger key. Nothing is published more than 24 hours after the deadline (a longer watchdog outage skips the date), for a calendar-excluded date or for a dry run that has not started. Once per date, retried on the next pass if the publish fails; detail carries `source: watchdog`, `sensorTimeout`, `ruleKeys`, `completedAt` and `actionHint` |
| `BASELINE_CAPTURE_FAILED` | Baseline capture error | Error occurred while capturing the post-run baseline at trigger completion |
| `SENSOR_DEADLINE_EXPIRED` | A run date passed its cutoff without starting | The run date is closed (`FAILED_FINAL`) by the stream-router or the watchdog's reconciliation when a sensor is processed after the cutoff, by the watchdog on its next pass for a date with a `RUN#` row, or by the orchestrator when a run is still evaluating at the cutoff, and from then nothing more starts for it; `source` says which; detail has `cutoff`, the text of `schedule.trigger.cutoff` in the current config, and `cutoffAt`, the cutoff instant the date was closed for (for the watchdog, the cutoff on the run's `RUN#` row, which can differ from `cutoff` after a config change); run it manually with `RERUN_REQUEST` |
| `SENSOR_INVALID` | A sensor row names no valid run date, so nothing started (or, for a validation rule sensor, its rule does not count it) | The stream-router saw a trigger sensor that passed its condition, a post-run rule's sensor or a validation rule's sensor, whose `data` has no `date`, a `date` that is not a `YYYY-MM-DD` or `YYYYMMDD` string (a DynamoDB Number included), or an `hour` that is not a string `00` to `23` (see [Run Date](../../configuration/pipelines/#run-date)). No lock, no execution, no late-data or post-run check. Once a day per pipeline, rule key and defect: a marker row `SENSOR_INVALID#<rule key>#<missing-date, bad-date or bad-hour>` with a 24 h TTL holds it, so per-period keys of one rule share it and another defect reports at once; a failed publish deletes the marker and the stream delivers the record again. No date and no problem row, so no reminders; sent to Slack (one thread per pipeline and UTC day) and to the SNS topics of the pipeline's level. Detail carries `sensorKey`, `role` (`trigger`, `post-run` or `rule`) and `reason`. A validation rule does not count such a row. The watchdog skips such a row without an event |
| `PIPELINE_EXCLUDED` | Pipeline excluded by calendar | Sensor, rerun, job-failure, or post-run drift skipped due to calendar exclusion. For a rerun request, detail carries the request's `reason` and `why` (`excluded by calendar`), and no job row is written |

### Rerun Events

Published by the **stream-router** when processing rerun requests and late data arrivals.

| Detail Type | Meaning | When |
|---|---|---|
| `LATE_DATA_ARRIVAL` | Sensor updated after job completed | The trigger sensor was written again for a `COMPLETED` date whose last run succeeded, inside the [watch window](../../configuration/pipelines/#watch-window). A `late-data` rerun request follows only until `job.maxAutoRerunAge` (default `120h`) has passed since completion and while `job.maxDriftReruns` (default 2) lasts. Writes no job row; a `rerun-accepted` job row does not count as a run. Once the budget is spent, or past the age, each further late trigger-sensor write inside the window publishes this again with no request, and `MANUAL_RERUN_REQUIRED` asks for a manual rerun instead |
| `RERUN_REJECTED` | Rerun request rejected | The date's run is still `RUNNING` (any reason; no budget is spent), the date has no trigger row (`no run to rerun for <date>`; no budget is spent), a manual request's budget (`job.maxManualReruns`) is spent, a `late-data` or `data-drift` request is over `job.maxDriftReruns` for a date that is not `COMPLETED` or whose last run did not succeed or has no job log row left (`drift rerun limit exceeded`; otherwise `MANUAL_RERUN_REQUIRED` follows instead), or the circuit breaker refused a manual request: the date's last run succeeded (a `rerun-accepted` job row does not count as a run), at least one sensor has a readable `updatedAt` ([accepted forms](../../configuration/pipelines/#pushing-sensor-data)), and none is later than that run. Late-data and drift requests skip the circuit breaker. Writes no job row; detail carries `reason` (the request's: `manual`, `late-data`, `data-drift` or the value written) and `why` (the rejection, as in the message) |
| `RERUN_ACCEPTED` | Rerun request accepted | Rerun passed the budget check, the date's run was not in progress (`RUNNING`), a manual request also passed the circuit breaker, and the trigger lock was reset |
| `MANUAL_RERUN_REQUIRED` | A completed date needs a manual rerun | The date's last run succeeded and its automatic reruns have ended, or its drift rerun budget `job.maxDriftReruns` is spent, but late data arrived inside the watch window past `job.maxAutoRerunAge` or with the budget spent (`source: sensor`, published after `LATE_DATA_ARRIVAL`) or after the window (alone), a post-run sensor drifted from its baseline past the age, with the budget spent, or after the window (`source: sensor`, in place of `POST_RUN_DRIFT`; after the window only while the date's baseline row exists, which expires 31 days after it is written), or an automatic rerun request was skipped when the stream-router handled it, past the age or the window or over the budget (`source: rerun-request`). Since the last run must be known to have succeeded, nothing is published once the run's job log row has expired (30 days after it is written). Published once per date, reason and completion: a marker row `manual-rerun-alert-<reason>#<date>` keeps the `completedAt` it was published for, written after the publish succeeds, so a rerun that completes later gets another. A later arrival for the same completion is only logged by the stream-router; if the pipeline's level has a reminder interval, the open problem repeats as `ALERT_REMINDER` (see [Reminders](#reminders)). A date with no `completedAt`, or an execution date the calendar excludes (a manual rerun of it is refused with `PIPELINE_EXCLUDED`), gets none. Detail carries `reason` (`late-data` or `data-drift`), `blockedBy` (`job.maxAutoRerunAge`, `postRun.watchWindow` or `job.maxDriftReruns`), `source`, `jobType` and `job` (the job's identifiers only, such as an `http` URL without user info, query or fragment and its method, a Glue `jobName` or a Lambda `functionName`; never headers, bodies, payloads or arguments), `lastRunId`, `startedAt`, `completedAt`, `finishedAgo`, `maxAutoRerunAge` and `watchWindow` (for `job.maxDriftReruns`, `rerunCount` and `budget` in their place), for a sensor write `sensorKey`, `sensorData` (left out with `sensorDataOmitted: true` above 32 KB) and `arrivedAt`, for drift also `driftField`, `previousCount`, `currentCount`, `delta`, `driftThreshold` and `baseline` (the baseline entry it was compared with, left out with `baselineOmitted: true` above 32 KB), for a request its `requestedAt`, then `rerunRequest` (the `table`, `PK`, `SK` and `reason: manual` of the row to write) and an `actionHint`. A key whose value is unknown is left out. Sent to Slack, also shown in the channel (see [Alert Dispatcher](#alert-dispatcher-slack)), as the reason, job, last run, finish time, arrival or request time, sensor key, for drift a line `Drift: <driftField> <previousCount> to <currentCount> (change <delta>, threshold <driftThreshold>)`, and action hint; never the sensor data, the baseline or the request row |

`MANUAL_RERUN_REQUIRED` publishes an `http` or `airflow` job's URL and a `databricks` workspace URL with their path (the query, fragment and user info are removed), so keep credentials in `headers`. It also copies the late sensor's data into the event unchanged (left out above 32 KB), so sensor rows should not hold secrets.

### Dry-Run Events

Published by the **stream-router** Lambda for pipelines with `dryRun: true`. These events record what Interlock *would* do without executing any jobs or starting Step Functions. They are for a date that has not started. A run that [started before the switch to dry run](../../guides/dry-run/#switching-a-live-pipeline-to-dry-run) publishes the live ones.

| Detail Type | Meaning | When |
|---|---|---|
| `DRY_RUN_WOULD_TRIGGER` | All validation rules passed | Interlock would have triggered the pipeline job at this time; detail carries `triggeredAt` and `rulesEvaluated` |
| `DRY_RUN_LATE_DATA` | Sensor updated after trigger point | A trigger sensor write that passes the trigger condition arrived after the date's dry-run marker was written; detail carries `triggeredAt` and `lateBy` |
| `DRY_RUN_SLA_PROJECTION` | Estimated completion vs. deadline | Published after `DRY_RUN_WOULD_TRIGGER` whenever `sla.expectedDuration` is set; projects whether `sla.deadline` and `sla.maxDuration` would be met |
| `DRY_RUN_DRIFT` | Post-run sensor data changed | Sensor value changed from its baseline; it would have triggered a drift re-run |
| `DRY_RUN_COMPLETED` | The dry-run trigger was recorded | Always the last event of a would-trigger, published right after `DRY_RUN_WOULD_TRIGGER` and any projection; carries the SLA verdict (`met`, `breach`, or `n/a`) |
| `DRY_RUN_WOULD_RERUN` | A rerun request would run | A `RERUN_REQUEST` for a dry-run pipeline passed the exclusion check, its rerun budget and the circuit breaker; detail carries `reason` and `circuitBreaker` (`passed`, `skipped (no job history)`, or `skipped (automatic request)` for a `late-data` or `data-drift` request) |
| `DRY_RUN_RERUN_REJECTED` | A rerun request would be refused | The date is excluded, the budget is spent, or the circuit breaker found no new sensor data for a manual request; detail carries `reason`, the kind of rejection (`excluded by calendar`, `limit exceeded` or `circuit breaker`), not the request's reason as in `RERUN_REJECTED` |
| `DRY_RUN_WOULD_RETRY` | A job failure would be retried | A `fail` or `timeout` row for a dry-run pipeline with retry budget left (`retries: 0`) |
| `DRY_RUN_RETRY_EXHAUSTED` | A job failure would end the date | As `DRY_RUN_WOULD_RETRY`, when the budget is zero, the date is excluded (`reason: excluded by calendar`) or the row's category is `CANCELLED` (`reason: cancelled`) |

The `DRY_RUN_SLA_PROJECTION` detail includes `status` (`"met"`, `"breach"`, or `"n/a"`), `triggeredAt`, `expectedDuration`, `estimatedCompletion` (trigger time plus `expectedDuration`), `deadline`, and `marginSeconds` fields. In dry-run events `deadline` is the breach time (RFC 3339, UTC), not the configured deadline. For a relative SLA (`sla.maxDuration`) `deadline` is the first sensor arrival plus `maxDuration`, and the detail adds `maxDuration` and `sensorArrivalAt`: the date's first sensor arrival, which a dry run records in its own `dry-run-first-sensor-arrival#<date>` row when a trigger sensor write first passes the trigger condition before the cutoff, or the trigger time when none was recorded. `marginSeconds` is whole seconds. With both SLAs `deadline` is the earlier breach time. The status is `"n/a"`, with no `deadline` or `marginSeconds`, when no breach time applies (a run date of the other form than `sla.deadline`, with no `maxDuration`) or one cannot be computed.

The `DRY_RUN_COMPLETED` detail includes `triggeredAt` and `slaStatus` (`"met"`, `"breach"`, or `"n/a"`). With a projection it also has `estimatedCompletion`, and `deadline` when the projection computed one; without `sla.expectedDuration` the status is `"n/a"`.

### Watchdog Events

Published by the **watchdog** Lambda, invoked on an EventBridge schedule (default: every 5 minutes).

| Detail Type | Meaning | When |
|---|---|---|
| `RELATIVE_SLA_WARNING` | A relative SLA (`sla.maxDuration`) is at risk | Once per date (daily or hourly, from 8 days before to 2 days after the current UTC date), on the first watchdog pass at or after first sensor arrival (for a run the watchdog started, the time it started it) + `maxDuration` - `expectedDuration` (75% of `maxDuration` without `expectedDuration`) and before the breach, unless a run of the date succeeded by the breach time (its trigger row's `firstCompletedAt` is at or before it), so a success after the warning time and before the breach sends no warning, and a date whose run failed, is still running or never started gets it. Detail carries `status` (the trigger row's, or `not started`), `source` (`watchdog`), `actionHint` (`no run of this date has succeeded yet, check it before the relative breach time`), `maxDuration`, `expectedDuration`, `sensorArrivalAt`, `warningAt` and `breachAt` |
| `RELATIVE_SLA_BREACH` | A relative SLA (`sla.maxDuration`) was exceeded | Once per date (daily or hourly, from 8 days before to 2 days after the current UTC date), on the first watchdog pass at or after first sensor arrival (for a run the watchdog started, the time it started it) + `maxDuration`, up to 24 hours after that time, unless a run of the date succeeded by the breach time (its trigger row's `firstCompletedAt` is at or before it), so a date whose run failed, is still running or never started gets it. A success before the breach followed by a rerun that runs past it sends none. A breach not sent within those 24 hours (a longer watchdog outage, say) is never sent. Detail carries `status`, `source` (`watchdog`), `actionHint` (`no run of this date succeeded by the relative breach time`), `maxDuration`, `sensorArrivalAt` and `breachAt`. The problem it opens reminds until a run of the date succeeds or the next run reaches its start-by (see [Reminders](#reminders)) |
| `RUN_OVERDUE` | A run is past its expected runtime and no SLA is watching it | On the first watchdog pass at or after the trigger row's `startedAt` + `overdueAfter` while the row is `RUNNING`. `overdueAfter` is stamped when the job starts: `sla.expectedDuration`, or `sla.maxDuration` without it, plus `sla.overdueGrace` (default `30m`). Only a run that no SLA watches gets it: a date that already has its SLA verdict (a rerun after the first run was judged), or a date with neither a breach time (from its `RUN#` row, else `sla.deadline` in the config) nor `sla.maxDuration` in the config. A run under a live SLA never gets it, however long it runs. Sent once per start: the marker `SENSOR#run-overdue#<date>` holds the `startedAt` it was sent for, so a later rerun that runs long is reported again. The marker is written after the publish succeeds, so a failed publish is retried on the next pass. It opens a problem that reminds at the interval of the pipeline's level until the run finishes or the next run reaches its start-by (see [Reminders](#reminders)). A start whose config has no `sla` keeps the `overdueAfter` of the earlier start, so a job reconfigured to run longer after `sla` was removed is reported at the old threshold. A calendar-excluded date is skipped. Detail carries `startedAt`, `overdueAfter`, `overdueAt`, `status` and `actionHint` |
| `IRREGULAR_SCHEDULE_MISSED` | An inclusion-calendar date has no run | Once per `schedule.include` date with no trigger row, once the date has begun in `schedule.timezone` (UTC when unset) and, when set, `schedule.time` on that date has passed; without `schedule.time` it fires at local midnight of the date. Only dates up to 8 days before the current date in `schedule.timezone` are checked, at most the 3 most recent. Retried on the next pass if the publish fails |
| `SCHEDULE_MISSED` | The job for a run date has not started by the cron's start-by time, so the SLA is at risk | Once per `RUN#` date of a cron pipeline, on the first watchdog pass after the start-by time; detail carries `cron` and `startBy`. A date that already ended `COMPLETED` or `FAILED_FINAL` (for example after `RETRY_EXHAUSTED`) is not reported |
| `TRIGGER_RECOVERED` | Sensor trigger condition met but no trigger existed | Watchdog re-evaluated sensor data and self-healed a trigger the stream-router missed. The recovered run records its first sensor arrival at this start, unless one is already recorded, so its SLA verdict counts `maxDuration` from it. A restart of a date whose evaluation was released publishes `JOB_TRIGGERED` instead |
| `WATCHDOG_DEGRADED` | One or more watchdog checks failed, or a `RUN#` row cannot be read | For failed checks, on each pass: the message lists them, detail carries `kind: check-failure` and `checks`, and `pipelineId` is empty (the event-sink row's PK is `PIPELINE#`), so it goes to the `critical` SNS topics. For a `RUN#` row that cannot be read, once per row: the event names the pipeline, its date is `run-` and 16 hex digits of the key's digest, detail carries `kind: bad-run-row`, `runKey` (quoted, cut to 64 bytes) and `reason`, it goes to Slack and the SNS topics of the pipeline's level and opens a problem that reminds until the row is fixed or deleted (see [Unreadable RUN# Rows](../../architecture/watchdog/#unreadable-run-rows)). A check failure is not sent to Slack |
| `CONFIG_INVALID` | A pipeline's `CONFIG` row was rejected, so that pipeline does not run | At the end of a watchdog pass, for a row whose PK is not `PIPELINE#<id>`, whose `config` is missing, not a string or not valid JSON for the config, or that fails validation (for example no `schedule.trigger` or no `schedule.trigger.cutoff`, an `sla` block with neither `deadline` nor `maxDuration`, a `deadline` that is not `HH:MM` or `:MM` or has no positive `expectedDuration`, a cutoff earlier than the `sla.deadline` breach, a trigger condition or `validation`/`postRun` rule that can never pass (an unknown `check`, a missing `key` or `field`, `equals` without a `value`, a threshold that is not a number, an `age_lt` that is not a positive Go duration), a rule `key` with `#` or equal to one of Interlock's own sensor row names, a `validation.trigger` other than `ALL` or `ANY` or `ANY` with no rules, or a `schedule.evaluation` window or interval that is not whole seconds of at least `1s`, an interval longer than the window, a window that allows more than 1000 evaluations, or a window plus `job.jobPollWindowSeconds` plus the longest [retry delay](../../configuration/pipelines/#retry-budgets) longer than `sfn_timeout_seconds`, a sum that is only a floor for the execution's length, so leave headroom). Once per broken config version and day: a marker row `CONFIG_INVALID#<hash>` with a 24 h TTL holds it, so a changed but still broken config reports at once, while a config fixed and broken again with the same content within 24 h does not report again. At most 20 reports per pass; the rest follow on later passes. In the watchdog's report, `pipelineId` is the parsed ID, or the raw PK, when that is a valid pipeline ID (1 to 31 of `A-Z`, `a-z`, `0-9`, `_` and `-`). Otherwise it is empty and the raw key is only in the message: the event-sink row's PK is `PIPELINE#`, the Slack header has no pipeline, and such reports share one Slack thread per UTC day. Detail carries `reason` (cut to 1 KB) and `hash` (first 16 hex characters of the SHA-256 of the `config` string, absent when there is none). The stream-router also publishes it, once per write and without a marker, for a `CONFIG` row written without `live = CONFIG`, which the config cache does not load, so the pipeline is not triggered or watched (see [Live Index](../../architecture/aws/#live-index)): `reason` is `CONFIG row has no live = CONFIG attribute, so Interlock does not trigger or watch the pipeline`, there is no `hash`, and `pipelineId` is set only for a `PIPELINE#<id>` key whose ID is valid |
| `ALERT_REMINDER` | A problem is still open | On a watchdog pass at least the level's reminder interval after the problem's last alert or reminder (see [Reminders](#reminders)). Carries the problem's pipeline, schedule and date; detail carries `problemType`, `firstSeen`, `openFor`, `reminder`, during a rerun `rerunInProgress: true`, and for a `RUN#` row that cannot be read its quoted `runKey`. Sent to Slack and to the SNS topics of its level |
| `REMINDERS_STOPPED` | A breaker row stopped one problem's reminders | On the first watchdog pass that finds a `STOP_REMINDERS#<date>#<type>` row for an open problem (see [Stopping Reminders](../../guides/stopping-reminders/)). Carries the problem's pipeline, schedule and date; detail carries `problemType`, `firstSeen` and, when the row sets them, `by` and `why`. Sent to Slack and to the SNS topics of its level |

## Event Payload Structure

Events follow the standard EventBridge envelope format:

```json
{
  "version": "0",
  "id": "abc123",
  "source": "interlock",
  "detail-type": "SLA_WARNING",
  "time": "2026-03-01T10:00:00Z",
  "region": "us-east-1",
  "resources": [],
  "detail": {
    "pipelineId": "gold-revenue",
    "scheduleId": "stream",
    "date": "2026-03-01",
    "criticality": "high",
    "summary": "HIGH gold-revenue SLA_WARNING 2026-03-01 key=gold-revenue#2026-03-01#SLA_WARNING",
    "problemKey": "gold-revenue#2026-03-01#SLA_WARNING",
    "message": "pipeline gold-revenue: SLA_WARNING",
    "timestamp": "2026-03-01T10:00:00.482913Z",
    "detail": {
      "status": "RUNNING",
      "source": "watchdog",
      "actionHint": "no run of this date has succeeded yet, check it before the breach time",
      "deadline": "10:30",
      "timezone": "UTC",
      "breachAt": "2026-03-01T10:30:00Z"
    }
  }
}
```

The outer `detail` object always includes `pipelineId`. `scheduleId` is `cron` for a pipeline with `schedule.cron` and `stream` for one with `schedule.include`. The inner `detail` map holds the fields of that event type; an event without any has none.

`criticality` is the pipeline's level from the [mapping file](../../configuration/mapping/): `critical`, `high`, `low` or `non-critical`. A rule matches it as `detail.criticality`. All four publishers set it on every event. A pipeline with no level in the mapping row, an event with no pipeline (`WATCHDOG_DEGRADED`), no mapping row, or a row the Lambda cannot read or decode gives `critical`, so a gap pages rather than going quiet; a failed read also logs a warning, and the event is still published. The publishers cache the row for 5 minutes, so a changed level reaches events within that time. `INFRA_ALARM` events come from CloudWatch, not from a publisher, and have no `criticality`.

`summary` is the one line sent to the SNS topics: the level in capitals, the pipeline, the detail type, the date and `key=<problemKey>`. `problemKey` is `<pipeline>#<date>#<detail-type>`, the same for every event of one problem, so a pager or ticket system can group on it. An event with no pipeline is named `interlock` and has neither a date nor a key (`CRITICAL interlock WATCHDOG_DEGRADED`); one with no date (`CONFIG_INVALID`, `SENSOR_INVALID`) has no key either. An `ALERT_REMINDER` names the problem's type, so its key is the problem's, and adds how long the problem is open and the reminder's number (see [Reminders](#reminders)); a `REMINDERS_STOPPED` names it the same way and adds who stopped the reminders: `CRITICAL orders-daily SCHEDULE_MISSED 2026-11-30 (reminders stopped by jsmith) key=orders-daily#2026-11-30#SCHEDULE_MISSED`, or `(reminders stopped)` with no `by`. Interlock itself does not group or drop repeats. A stream record the stream-router retries after a failed write or publish (see [stream-router](../../architecture/aws/#stream-router)) can send an alert again that its earlier try sent, such as `LATE_DATA_ARRIVAL` when the rerun request after it could not be written. A record that keeps failing repeats what its earlier tries published, such as `LATE_DATA_ARRIVAL`, `POST_RUN_DRIFT` or `MANUAL_RERUN_REQUIRED`, up to four times (the first try and 3 retries) before it goes to the stream DLQ, whose alarm fires. The later records of its batch are tried again with it and can repeat their events too.

`problem` is `true` on an event whose publisher tried to open its problem row (see [Reminders](#reminders)), also when that write failed, and absent otherwise.

## Reminders

An event of one of twelve types opens a problem (a `PROBLEM#` row, see [Control Table](../../architecture/aws/#control-table)) for its pipeline and date: `MANUAL_RERUN_REQUIRED`, `SCHEDULE_MISSED`, `IRREGULAR_SCHEDULE_MISSED`, `SENSOR_DEADLINE_EXPIRED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SLA_BREACH`, `RELATIVE_SLA_BREACH`, `RUN_OVERDUE`, `SFN_TIMEOUT`, `INFRA_FAILURE` and `JOB_OUTCOME_UNKNOWN`. The watchdog also opens one for each `RUN#` row it cannot read, under `WATCHDOG_DEGRADED` (see [Unreadable RUN# Rows](../../architecture/watchdog/#unreadable-run-rows)). While the problem is open, the watchdog repeats it as `ALERT_REMINDER` at the interval of the pipeline's level, set by `levels.<name>.reminder` in the [mapping file](../../configuration/mapping/): by default `10m` for `critical`, `30m` for `high`, `2h` for `low` and `none` for `non-critical`. A level whose reminder is `none` opens no problem and gets no reminders, except for a `RUN#` row that cannot be read, whose problem opens at every level and reminds only where the level does. The publisher writes the row before it publishes the event, and the event-sink writes it again on delivery unless it is open already, so a row the publisher could not write is still opened. A sink write that fails is retried with the delivery (2 retries), after which the event goes to the event-sink DLQ. A late delivery can open a row whose problem has already cleared, and the next watchdog pass deletes it before any reminder is due. A level missing from the mapping row, or a reminder that does not parse (possible only in a row written by hand), reminds on every pass and logs a warning naming the level; with no mapping row, or one that does not decode, every problem does. A mapping read that fails sends nothing that pass and marks the watchdog degraded.

A reminder goes out on the first watchdog pass at least the interval, less one minute, after the previous alert or reminder. It can therefore come up to a minute early, which keeps a `10m` reminder on a 5-minute schedule from slipping to 15 minutes when a pass lands a few seconds early, or up to one `watchdog_schedule` interval late (5 minutes by default); the next interval counts from that send. The problem clears when its run starts, finishes or succeeds, depending on the type (see [Clearing Open Problems](../../architecture/watchdog/#clearing-open-problems)), and a date problem ends in any case when a later run of the pipeline reaches its start-by (see [Rollover](../../architecture/watchdog/#rollover)). The pass that sees either deletes the row and sends nothing more. A problem whose pipeline config is rejected keeps reminding.

A problem that will not clear, such as a retired feed with no run expected, can have its reminders stopped by hand: a `STOP_REMINDERS#<date>#<type>` row under the pipeline's key makes the next pass publish `REMINDERS_STOPPED` in place of the reminder and send nothing more for that problem until the row is deleted (see [Stopping Reminders](../../guides/stopping-reminders/)).

The reminder names the problem's type, how long it has been open in whole minutes, and its number, counting from 1 for the first reminder after the alert. Its `summary` and `problemKey` are those of the problem, so a pager groups them: `CRITICAL orders-daily SCHEDULE_MISSED 2026-11-30 (open 10m, reminder 1) key=orders-daily#2026-11-30#SCHEDULE_MISSED`. The Slack message says the same: `SCHEDULE_MISSED open 10m, reminder 1`. In Slack it is a reply in the date's thread (it starts one if none exists), not shown in the channel, so the thread keeps the problem's history and the SNS topics carry the repeat. For `SENSOR_DEADLINE_EXPIRED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SFN_TIMEOUT`, `INFRA_FAILURE` and `JOB_OUTCOME_UNKNOWN`, which clear when a run completes, a date whose trigger row is `RUNNING` has a rerun going, and the reminder adds `rerun in progress`. For a `RUN_OVERDUE` that row is the late run itself, and for an SLA breach it is the late run or a rerun after a failed one. Neither is flagged.

A reminder that cannot be published leaves the row as it was, so the next pass sends it, and the watchdog reports `WATCHDOG_DEGRADED`. If the row cannot be updated after a send, the watchdog logs a warning and the next pass may send the same reminder again.

## Paging by Criticality

Set `alert_sns_topic_arns` to send problem events to SNS topics you own, up to 5 per level, in the deployment's region. SNS then reaches PagerDuty, SMS, email or anything else subscribed. Slack still gets every level.

```hcl
module "interlock" {
  source = "path/to/interlock/deploy/terraform"

  alert_sns_topic_arns = {
    critical = [aws_sns_topic.pager.arn]
    high     = [aws_sns_topic.team_email.arn]
  }
  # ...
}
```

For each level with a topic the module creates a rule `{environment}-interlock-sns-<level>` on the Interlock bus that matches `detail.criticality` and these detail types: `JOB_FAILED`, `JOB_CANCELLED`, `JOB_OUTCOME_UNKNOWN`, `INFRA_FAILURE`, `SFN_TIMEOUT`, `POST_RUN_FAILED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SCHEDULE_MISSED`, `IRREGULAR_SCHEDULE_MISSED`, `SENSOR_DEADLINE_EXPIRED`, `SLA_BREACH`, `RELATIVE_SLA_BREACH`, `MANUAL_RERUN_REQUIRED`, `CONFIG_INVALID`, `SENSOR_INVALID`, `WATCHDOG_DEGRADED`, `ALERT_REMINDER` and `REMINDERS_STOPPED`. Other types, among them `POST_RUN_DRIFT` and the warnings (`JOB_RUNNING_LONG` too), go to Slack only; drift pages when it asks for a manual rerun (`MANUAL_RERUN_REQUIRED`). `POST_RUN_SENSOR_MISSING` and `BASELINE_CAPTURE_FAILED` are Slack only too: the run succeeded and only a post-run check could not run, which can wait for working hours. Every topic of the level is a target, and the message is the event's `summary`:

```
CRITICAL orders-daily RETRY_EXHAUSTED 2026-11-30 key=orders-daily#2026-11-30#RETRY_EXHAUSTED
```

An event with no pipeline (`WATCHDOG_DEGRADED`) or an unreadable mapping row is `critical`, so it reaches the critical topics. Each level rule has a `FailedInvocations` alarm (`{environment}-interlock-rule-sns_<level>-failed-invocations`); it fires when EventBridge cannot publish to a topic, most often because the topic policy does not allow it. EventBridge drops an event refused for missing permissions at once and retries other failed publishes for up to 24 hours before dropping them, so that alarm is the signal. The event's own Slack alert is a second one for every routed type except a `WATCHDOG_DEGRADED` check failure, which is not sent to Slack. CloudWatch alarms go to the `critical` topics as well (see [SNS Integration](#sns-integration)). The topic and key policies the topics need are in [SNS Topics](../../deployment/terraform/#sns-topics).

The LocalStack e2e run creates the `critical` and `high` rules, each with a topic that a capture queue subscribes to. Delivery to a pager, phone or email, topic policies and CloudWatch alarm actions are not run there; `terraform test` checks the rules, targets and alarm actions.

## Creating EventBridge Rules

Subscribe to events by creating EventBridge rules that match on `detail-type`. Route matched events to any supported EventBridge target.

### Route SLA Warnings to SNS

Problem events, `SLA_BREACH` among them, reach SNS through `alert_sns_topic_arns` (see [Paging by Criticality](#paging-by-criticality)). A rule of your own is for types the module does not route to SNS, such as `SLA_WARNING`. Sending a type the module already routes to the same SNS topic delivers it twice.

```hcl
resource "aws_cloudwatch_event_rule" "sla_warnings" {
  name           = "interlock-sla-warnings"
  event_bus_name = module.interlock.event_bus_name

  event_pattern = jsonencode({
    "detail-type" = ["SLA_WARNING"]
  })
}

resource "aws_cloudwatch_event_target" "sla_warnings_to_sns" {
  rule           = aws_cloudwatch_event_rule.sla_warnings.name
  event_bus_name = module.interlock.event_bus_name
  target_id      = "sla-warnings-to-sns"
  arn            = aws_sns_topic.alerts.arn
}
```

### Route All Events to CloudWatch Logs

```hcl
resource "aws_cloudwatch_event_rule" "all_events" {
  name           = "interlock-all-events"
  event_bus_name = module.interlock.event_bus_name

  event_pattern = jsonencode({
    source = ["interlock"]
  })
}

resource "aws_cloudwatch_event_target" "to_cloudwatch" {
  rule           = aws_cloudwatch_event_rule.all_events.name
  event_bus_name = module.interlock.event_bus_name
  target_id      = "to-cloudwatch"
  arn            = aws_cloudwatch_log_group.interlock_events.arn
}
```

### Route Job Failures to a Lambda for Custom Handling

```hcl
resource "aws_cloudwatch_event_rule" "job_failures" {
  name           = "interlock-job-failures"
  event_bus_name = module.interlock.event_bus_name

  event_pattern = jsonencode({
    "detail-type" = ["JOB_FAILED", "RETRY_EXHAUSTED"]
  })
}

resource "aws_cloudwatch_event_target" "failure_handler" {
  rule           = aws_cloudwatch_event_rule.job_failures.name
  event_bus_name = module.interlock.event_bus_name
  target_id      = "failure-handler"
  arn            = aws_lambda_function.failure_handler.arn
}
```

### Filter by Pipeline ID

```hcl
resource "aws_cloudwatch_event_rule" "gold_pipeline_events" {
  name           = "interlock-gold-pipeline"
  event_bus_name = module.interlock.event_bus_name

  event_pattern = jsonencode({
    source      = ["interlock"]
    detail = {
      pipelineId = ["gold-revenue"]
    }
  })
}
```

## Built-In Observability

### Event Sink

The Terraform module deploys an `event-sink` Lambda that captures all EventBridge events to a DynamoDB events table. This provides a queryable audit log without any additional configuration.

The events table uses:
- **PK**: `PIPELINE#{pipelineId}` — all events for a pipeline
- **SK**: `{tsMillis}#{eventType}#{hash}`, sorted by the event's time in epoch milliseconds. `hash` is the first 16 hex characters of the SHA-256 of the event's content. Two events of one type in the same millisecond each keep their row. An event delivered more than once is one row.
- **GSI1**: `eventType` → `timestamp` — query all events of a given type

The table is named `{env}-interlock-events`. Each event row also holds `eventType`, `timestamp` (epoch milliseconds, a number), `pipelineId`, `scheduleId`, `date` (the run date, empty for events without one), `message`, `criticality` (the event's level; absent when the event has none, as for `INFRA_ALARM`) and `ttl`. An event with details has them in the map `detail`, whose keys differ per event type. A `JOB_FAILED` row as plain JSON, without `PK`, `SK`, `eventType`, `timestamp` and `ttl`:

```json
{
  "pipelineId": "gold-revenue",
  "scheduleId": "stream",
  "date": "2026-03-04",
  "criticality": "high",
  "message": "job fail for gold-revenue: table not found",
  "detail": {
    "event": "fail",
    "error": "table not found",
    "runId": "jr_0123456789",
    "category": "PERMANENT"
  }
}
```

The details of an `SLA_WARNING` or `SLA_BREACH` row are `status` (the trigger row's, or `not started`), `source` (`watchdog`), `actionHint`, `deadline`, `timezone` and `breachAt`. Those of `SLA_MET` are:

- `source` (`cancel`), `breachAt` and `status` (`COMPLETED`): how the run ended, or the trigger row's status when CompleteTrigger failed.
- `deadline` and `timezone` when the execution started with an `sla.deadline`, whether the verdict is against that deadline or the run's `RUN#` row.
- `maxDuration` and `sensorArrivalAt` instead when it is against a relative SLA. With both a `deadline` and a `maxDuration`, the relative SLA decides once the first sensor arrival is known.

`deadline` is the configured `HH:MM` or `:MM`. `timezone` is `sla.timezone`, or `UTC` when unset. `breachAt` is the breach time in UTC (RFC 3339). In an `SLA_WARNING` or `SLA_BREACH` `breachAt` is the run's `slaBreachAt` from its `RUN#` row, while `deadline` and `timezone` are the config's when the watchdog sends the alert, so a run that started before the deadline moved shows the new `deadline` beside its own `breachAt`, and one whose `sla` was removed has neither. In a verdict `breachAt` is the time the run was judged against: the `slaBreachAt` on its `RUN#` row when the watchdog wrote the row, and otherwise the breach the step computes from the deadline. `deadline` and `timezone` there are the config's when the execution started.

`INFRA_ALARM` rows are under `PIPELINE#INFRASTRUCTURE` and carry the time of the alarm's state change.

Records expire after a configurable TTL (default: 90 days via the `events_table_ttl_days` variable).

An event the event-sink could not write is kept for 14 days in the event-sink DLQ, which has its own [alarm](#cloudwatch-alarms). See [Unwritten Events](../../deployment/terraform/#unwritten-events) for what a message holds and how to write the event later.

An event EventBridge could not hand to the event-sink within an hour is kept for 14 days in the event-sink delivery DLQ, which also has an [alarm](#cloudwatch-alarms). See [Undelivered Events](../../deployment/terraform/#undelivered-events).

An SLA warning or breach the watchdog could not publish is sent on its next pass, up to 24 hours after the breach time (see [Deadline Evaluation](../../configuration/schedules/#deadline-evaluation)).

#### Querying Events

One pipeline in a time range. `SK` is a string and starts with the milliseconds, so `:from` is the first millisecond to return and `:to` the one after the last:

```bash
aws dynamodb query --table-name dev-interlock-events \
  --key-condition-expression 'PK = :pk AND SK BETWEEN :from AND :to' \
  --expression-attribute-values '{
    ":pk": {"S": "PIPELINE#gold-revenue"},
    ":from": {"S": "1772582400000"},
    ":to": {"S": "1772668800000"}
  }'
```

One event type across all pipelines. `timestamp` is a number and a DynamoDB reserved word, and both ends of the range are included:

```bash
aws dynamodb query --table-name dev-interlock-events --index-name GSI1 \
  --key-condition-expression 'eventType = :type AND #ts BETWEEN :from AND :to' \
  --expression-attribute-names '{"#ts": "timestamp"}' \
  --expression-attribute-values '{
    ":type": {"S": "JOB_FAILED"},
    ":from": {"N": "1772582400000"},
    ":to": {"N": "1772668799999"}
  }'
```

One run date of a pipeline. `date` is a reserved word too. The filter runs after the rows are read, so this query reads every event row of the pipeline. To read less, replace `SK < :letters` with a range of milliseconds as in the first query. Make it wide enough: events for a run date are stamped when they happen, which can be days later.

```bash
aws dynamodb query --table-name dev-interlock-events \
  --key-condition-expression 'PK = :pk AND SK < :letters' \
  --filter-expression '#d = :date' \
  --expression-attribute-names '{"#d": "date"}' \
  --expression-attribute-values '{
    ":pk": {"S": "PIPELINE#gold-revenue"},
    ":letters": {"S": "A"},
    ":date": {"S": "2026-03-04"}
  }'
```

The alert-dispatcher keeps its Slack thread records in the same table under the same `PK`, with an `SK` that starts with `THREAD`. A query on `PK` alone returns them too; `SK < "A"` leaves them out. The table does not record whether an alert was posted to Slack: an alert that could not be posted ends in the alert DLQ, which has its own [alarm](#cloudwatch-alarms).

### Alert Dispatcher (Slack)

The module deploys an `alert-dispatcher` Lambda that reads from an SQS alert queue and posts formatted notifications to Slack using the Bot API (`chat.postMessage`).

**Configuration:**

| Variable | Description |
|---|---|
| `slack_secret_arn` | ARN of a Secrets Manager secret whose value is the bot token as a plain string (not JSON), with `chat:write` scope. Read at the dispatcher's cold start |
| `slack_channel_id` | Channel ID to post alerts to |
| `slack_bot_token` | Deprecated: the token as a plain Terraform value (sensitive). Setting it without `slack_secret_arn` makes the plan print a deprecation warning. When both are set, the secret wins |

With `slack_bot_token`, `slack_secret_arn` and `slack_channel_id` all empty, the dispatcher runs in logging-only mode and writes each alert to its log; once a token or secret is set, `slack_channel_id` is required.

**Message text**: the first line is `<icon> *<detail-type>* | <pipeline> | <date> | <criticality>`, for example `*JOB_FAILED* | orders-daily | 2026-11-30 | critical` after the icon. An event without a `criticality` (`INFRA_ALARM`) has no level at the end. Each message starts with the icon. A red circle marks failures, cancelled jobs, timeouts, SLA breaches, missed schedules and cutoffs, post-run drift, `CONFIG_INVALID`, `SENSOR_INVALID`, `INFRA_ALARM`, `MANUAL_RERUN_REQUIRED` and `ALERT_REMINDER`; a yellow circle marks `SLA_WARNING`, `RELATIVE_SLA_WARNING` and `JOB_RUNNING_LONG`; a check mark marks `SLA_MET`. Every other event gets an info icon, among them `POST_RUN_SENSOR_MISSING`, `RERUN_REJECTED`, `REMINDERS_STOPPED` and the dry-run events. In event values, control characters (newlines and tabs too), line and paragraph separators and bidirectional controls become spaces, and `&`, `<` and `>` are escaped. An SLA alert with a `deadline` shows it as `Deadline 06:00 America/New_York (2026-03-01T11:00:00Z)`: the configured deadline, its time zone and the breach time in UTC.

**Message threading**: alerts with a run date share one Slack thread per pipeline, schedule and date. `CONFIG_INVALID` and `SENSOR_INVALID`, which have no run date, share one thread per pipeline and UTC day. The day is the one on which the alert was queued for Slack, not the one on which it was delivered. The first alert starts the thread and later ones reply in it. Replies in a day thread also show in the channel; replies in a run date's thread do not, except `MANUAL_RERUN_REQUIRED`, which can come days after the date's other alerts. A thread belongs to its channel: after `slack_channel_id` changes, the next alert of each thread starts it again in the new channel. Thread records are stored in the events table and expire with the same TTL. Each `INFRA_ALARM` posts in the channel on its own, outside any thread, because a day's alarms are about unrelated components.

**Delivery retries**: an alert that could not be posted is tried again after 60, 120, 240 and 480 seconds, then every 900. A random extra of up to half the wait is added, so alerts that failed together do not come back together. A `Retry-After` header (whole seconds) longer than the wait replaces it, up to 3600 seconds, with the same extra. That makes 10 tries over about 90 to 135 minutes, or up to about 10 hours when Slack keeps asking for an hour. One wait after the last try, SQS moves the alert to the alert DLQ, which keeps it for 14 days from when it was first queued. A message that cannot be read takes the same path. If the dispatcher could not set a wait (it timed out or did not start, or SQS refused), the alert comes back after the queue's 180 second visibility timeout; 10 tries that all end that way take about 27 minutes.

- A post that timed out may already have been delivered, so a retry can show the same alert twice.
- A retried alert can arrive after later alerts of the same date, and the first one posted starts the thread.
- A permanent error, such as a revoked token or an unknown channel, is retried like a passing one: 10 tries over about 90 to 135 minutes, then the DLQ 15 to 23 minutes later. The alert is not posted. The DLQ depth alarm fires, but its own Slack message fails the same way, and the Lambda error alarm does not count a failed post. Set a `critical` topic in `alert_sns_topic_arns` to hear about it. Once the cause is fixed, alerts still in the queue are delivered at their next try (a new secret value is read at the dispatcher's next cold start). Those in the DLQ stay until you redrive them to the alert queue.

**SLA warning suppression**: a pass at or after the breach time sends only the `SLA_BREACH`, so a date first seen past its breach gets no `SLA_WARNING`.

**SLA run check**: the watchdog reads the date's state before it sends `SLA_WARNING` or `SLA_BREACH`. It sends nothing for a dry run that has not started, or for a date with no `RUN#` row. A run that started before its pipeline was switched to dry run still alerts. A failed read skips the date until the next pass, and a failed `RUN#` query fails the check (`WATCHDOG_DEGRADED`). Each alert writes a marker under `SENSOR#`, `sla-warning-check#<date>` or `sla-breach-check#<date>`, after it is published, so a failed publish is sent on the next pass. [Deadline Evaluation](../../configuration/schedules/#deadline-evaluation) lists every check.

## Consumer Patterns

Since EventBridge supports many target types, you can build any alert delivery pattern:

| Pattern | EventBridge Target | Use Case |
|---|---|---|
| PagerDuty / Slack | SNS topic with subscription | Early notice of types the module does not page on, such as `SLA_WARNING` (problem events reach SNS through `alert_sns_topic_arns`) |
| Audit log | CloudWatch Logs log group | Compliance and debugging |
| Custom processing | Lambda function | Enrich, deduplicate, or aggregate events |
| Queue for batch processing | SQS queue | Downstream systems that process events in batches |
| Cross-account delivery | EventBridge in another account | Centralized observability |

## CloudWatch Alarms

The Terraform module creates CloudWatch alarms that monitor infrastructure health independently of pipeline events. Alarm state changes are reshaped into `INFRA_ALARM` events via EventBridge input transformers. Every state change of an Interlock alarm (to `ALARM`, `OK` or `INSUFFICIENT_DATA`) goes to event-sink; only a change to `ALARM` of a component composite alarm or of an alarm that notifies alone goes to the alert queue and Slack (see [One Notification per Component](#one-notification-per-component)).

### Alarm Categories

| Category | Count | Metric | Threshold |
|---|---|---|---|
| Lambda errors | 6 (one per function) | `Errors` | `>= 1` per 5-minute period |
| Step Functions failures | 1 | `ExecutionsFailed` | `>= 1` per 5-minute period |
| DLQ depth | 5 (control, joblog, alert, event-sink, event-sink delivery) | `ApproximateNumberOfMessagesVisible` | `>= 1` |
| Stream iterator age | 1 (stream-router, covers the control and joblog streams) | `IteratorAge` | `>= 300,000ms` (5 minutes) |
| Alert rule delivery | 3 (the `alert_events`, `alert_bad_run_row` and `cw_alarm_alert` rules, which send alerts to the alert queue), plus one per level rule of `alert_sns_topic_arns` | `FailedInvocations` | `>= 1` per 5-minute period |
| Watchdog heartbeat | 1 (`{environment}-interlock-watchdog-heartbeat`) | watchdog `Invocations` | `< 1` in every 5-minute period for `watchdog_heartbeat_minutes` (default 15); no data counts as breaching |

The heartbeat alarm is the one that fires when something stops: if the watchdog's schedule rule is disabled or stalls, or the function is never invoked, its `Errors` alarm stays `OK` while missed-schedule, SLA, cutoff, stale-run and post-run checks stop. It is a member of the `{environment}-interlock-component-watchdog` composite alarm, so its change to `ALARM` raises that composite, which reaches Slack as an `INFRA_ALARM` and the `critical` SNS topics when they are set. It returns to `OK` once the watchdog runs again.

On a first deploy, expect one heartbeat `ALARM` and one watchdog composite alert: the periods before the watchdog's first run have no invocations, and missing data counts as breaching. It clears within about `watchdog_heartbeat_minutes` (15 by default), once the watchdog has run. This is expected, not a fault.

### How It Works

1. CloudWatch changes an alarm's state, for example to `ALARM` when a metric crosses its threshold
2. The alarm state change publishes to the default EventBridge bus
3. Two EventBridge rules match the module's alarms (names starting `{environment}-interlock-`), each with an **input transformer** that reshapes the change into an `INFRA_ALARM` event with the standard Interlock event structure
4. One rule sends every state change to event-sink (→ events table); the other sends only changes to `ALARM` of the composites (names starting `{environment}-interlock-component-`) and of the alarms that notify alone, listed by name, to the SQS alert queue (→ alert-dispatcher → Slack)

### One Notification per Component

One fault often raises several alarms of a component, such as the stream-router's `Errors` and iterator age alarms. The alarms that clear by themselves are members of one composite alarm per component, `{environment}-interlock-component-<component>`, which goes to `ALARM` when any member does. Members have no actions and are not sent to Slack; the composite notifies once, and its state reason names the member that changed.

| Component | Members |
|---|---|
| `stream` | stream-router `Errors`, stream iterator age |
| `execution` | orchestrator `Errors`, Step Functions failures |
| `watchdog` | watchdog `Errors`, watchdog heartbeat |
| `alerting` | alert-dispatcher `Errors`, every alert rule delivery alarm |

The five DLQ depth alarms notify alone: a queue alarm stays in `ALARM` until the queue is drained, which would hold a composite in `ALARM` and hide later faults. The sla-monitor and event-sink `Errors` alarms notify alone too. CloudWatch notifies on a change of state only, so a second member going to `ALARM` while its composite is in `ALARM` sends nothing new; it is still an `INFRA_ALARM` row in the events table. The [Terraform guide](../../deployment/terraform/#one-notification-per-component) lists the alarm names.

### SNS Integration

An alarm belongs to no pipeline, so each component composite alarm and each alarm that notifies alone notifies the `critical` topics of `alert_sns_topic_arns` (its alarm actions) when it enters `ALARM`, alongside the EventBridge route. Composite members have no actions. A return to `OK` notifies no topic; it is recorded in the events table. With no `critical` topics the alarms have no actions. No EventBridge rule sends `INFRA_ALARM` to SNS, so a fault pages once. The message is CloudWatch's own alarm notification, not a `summary` line.
