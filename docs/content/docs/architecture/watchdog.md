---
title: Watchdog
weight: 3
description: Run reconciliation and ten scheduled checks for stale runs, overdue runs no SLA watches, missed cron schedules, missed inclusion-calendar dates, missed triggers, cutoffs, post-run sensors, SLA alerts, invalid configs and open problems.
---

The watchdog is one of six Lambda functions in the Interlock framework. It runs independently on an EventBridge schedule (default: every 5 minutes). Each pass first writes each pipeline's expected runs (`RUN#` rows) from its schedule, then runs ten checks in a table-driven loop to detect silent failures:

0. **Run reconciliation** -- creates, rewrites and deletes `RUN#` rows so they follow each pipeline's schedule (see [Run Reconciliation](#run-reconciliation)). It runs first, so the checks below read the rows it wrote
1. **Stale triggers** -- a Step Function execution started but never completed (timeout, infrastructure failure)
2. **Overdue runs** -- a `RUNNING` trigger row past its `startedAt` + `overdueAfter` whose run no SLA watches (its date has an SLA verdict, or it has neither a breach time nor `sla.maxDuration`) gets one `RUN_OVERDUE` per start (see [Watchdog Events](../../reference/alerting/#watchdog-events)). The row is read again before the alert, so a run that finished or started again since the index read is left alone. A failed read skips the run until the next pass
3. **Missed schedules** -- a cron pipeline's job has not started by the `startBy` stored in its `RUN#` row
4. **Missed inclusion schedules** -- a pipeline with an inclusion calendar has no trigger on a scheduled date. The check starts when the date begins in `schedule.timezone` (UTC when unset), or at `schedule.time` on that date when it is set; without `schedule.time` it fires at local midnight of the date, so set `time` to avoid an alert before the run is due. A date whose evaluation was released before its cutoff has no trigger row either, so `IRREGULAR_SCHEDULE_MISSED` fires once for it, as for a date that never started. The once-per-date marker (`SENSOR#irregular-missed-check#<date>`) is written only after the publish succeeds, so a failed publish is retried on the next pass. Each pass checks only inclusion dates up to 8 days before the current date in `schedule.timezone` (that date included), at most the 3 most recent of them; a missed date older than that is not reported. A calendar-excluded date is skipped. The start-by of a date is the `startBy` of its `RUN#` row when the row has one, so a run keeps the start-by it was scheduled with. A date with no row (listed after its cutoff, or from before the first deploy) or a row with no `startBy` is checked from `schedule.time` in the config, as above. The rows over the listed dates are read with one consistent Query per pipeline. A failed read, or a row that does not read, is logged as a WARN, and every date is then checked from the config
5. **Sensor-trigger reconciliation** -- a sensor-triggered pipeline's conditions (with or without `schedule.cron`) are met but no trigger exists (self-heals missed triggers); past the date's cutoff it closes the date with `FAILED_FINAL` and one `SENSOR_DEADLINE_EXPIRED` instead of starting it. A run it starts records the date's first sensor arrival at that start, unless one is already recorded, so its SLA verdict counts `maxDuration` from it. A sensor naming a calendar-excluded run date is skipped, whatever the current day. A row with no valid run date (no `date`, a bad `date` or a bad `hour`) is skipped with an info log and no event; the stream-router reports it as `SENSOR_INVALID`. Each pass reads the pipeline's sensor rows whose keys begin with the trigger key with one consistent Query (a key that only begins with it, such as `orders2` for `orders`, is read and skipped), then its trigger rows over the dates it acts on with one consistent Query (a failed Query is logged and skips the pipeline until the next pass). The cutoff is the `cutoffAt` of the date's `RUN#` row, so a run keeps the cutoff it was scheduled with. A date with no row, or a row written by hand (no `scheduledFrom`), takes `schedule.trigger.cutoff` from the config. The rows over the dates are read with one consistent Query at the first date with no trigger row. When that read fails or holds a row that does not read, the check logs a WARN and takes the config's cutoff for every date, so self-heal goes on (the other checks alert the row). A date is acted on until 8 days after the config's cutoff, however old the date is: that bound is the watchdog's lookback, not a run's time. A ready sensor row with no trigger row for a date more than 8 days past its cutoff is never closed by the watchdog; the stream-router closes the date when the row is written again. Interlock never deletes the sensor rows you write, so give per-period trigger rows a `ttl` (see [Pushing Sensor Data](../../configuration/pipelines/#pushing-sensor-data))
6. **Cutoffs** -- an expected run date (`RUN#` row) passed the row's `cutoffAt` without starting (`schedule.trigger.cutoff` from the config for a row written by hand, one with no `scheduledFrom`); it is closed with `FAILED_FINAL` and one `SENSOR_DEADLINE_EXPIRED`
7. **Missing post-run sensors** -- a pipeline completed but the expected post-run sensor never arrived
8. **SLA alerts** (`sla-alerts`) -- for each `RUN#` date, `SLA_WARNING` and `SLA_BREACH` at the row's `slaWarningAt` and `slaBreachAt` (from `sla.deadline` in the config for a row written by hand, with no `scheduledFrom`), so a started run keeps the SLA its row holds after `sla` changes or is removed. For a pipeline with `maxDuration`, `RELATIVE_SLA_WARNING` once at first sensor arrival + `maxDuration` - `expectedDuration` (75% of `maxDuration` without `expectedDuration`), then `RELATIVE_SLA_BREACH` once at arrival + `maxDuration`. Each kind alerts on its own, and each alert goes out once, on the first pass at or after its time, unless a run of the date succeeded by the breach time (`firstCompletedAt` on the trigger row at or before it). A failed, running or not started date alerts, and an SLA verdict does not stop an alert. A failed `RUN#` or first sensor arrival query fails the check (`WATCHDOG_DEGRADED`). Run dates, daily and hourly, are checked from 8 days before to 2 days after today (UTC). Nothing is sent once a breach time is more than 24 hours past, so an alert the watchdog could not send by then (an outage, say) is lost. For a run the watchdog started itself, the arrival is the time it started it. A calendar-excluded run date gets no SLA alert (see [Deadline Evaluation](../../configuration/schedules/#deadline-evaluation))
9. **Invalid configs** -- a pipeline's `CONFIG` row was rejected (malformed or failing validation), so that pipeline is skipped while the others run; reported as `CONFIG_INVALID` once per broken config version and day
10. **Open problems** -- a `PROBLEM#` row whose problem has cleared, or whose pipeline's next run reached its start-by, is deleted (see [Clearing Open Problems](#clearing-open-problems)), and one still open is repeated as `ALERT_REMINDER` at its level's interval (see [Reminders](../../reference/alerting/#reminders))

A dry-run pipeline is skipped by every check except run reconciliation, stale triggers, overdue runs, invalid configs, open problems, SLA alerts and post-run sensors. SLA alerts act only on a date [that has started](../../guides/dry-run/#switching-a-live-pipeline-to-dry-run): a failed read of its trigger rows is logged and skips the date until the next pass. The overdue check acts only on a run whose job started, and the post-run sensor check reads only `COMPLETED` rows, so the dates of both have all started.

In STAMP terms, these are safety constraint violations caused by _what didn't happen_ rather than what went wrong.

## Problem

Interlock's event-driven architecture (sensor write -> DynamoDB Stream -> Step Function) only acts when data arrives. Two failure modes escape this detection:

**Stale triggers**: A Step Function execution starts but gets stuck or times out silently. The trigger lock remains in `RUNNING` status indefinitely.

**Missed schedules**: Upstream ingestion fails silently for a cron-scheduled pipeline. No sensor data arrives, no trigger fires, no SLA check ever runs. The pipeline is silently skipped with zero alerts.

This is a classic STAMP gap: the control structure assumes the controlled process always produces feedback. When it doesn't, the controller never acts.

## Stale Trigger Detection

The watchdog queries the control table's [live index](../aws/#live-index) for `TRIGGER#` records with `RUNNING` status and checks whether their stale deadline (`staleAt`) has passed.

### Algorithm

```
Query the live index for live = RUNNING, filtered to status = RUNNING

For each trigger:
  If staleAt > 0 and now > staleAt → stale
  Otherwise → not stale (skip)

  Parse pipeline ID, schedule, date from PK/SK
  Read the row by key; skip it unless it is still RUNNING and stale
  Publish SFN_TIMEOUT event to EventBridge
  If the publish failed → skip (still RUNNING, retried next pass)
  Set FAILED_FINAL only if still RUNNING with the staleAt read
```

### Stale Threshold

A running trigger row carries its stale deadline as `staleAt`: `sfn_timeout_seconds` plus 30 minutes (4h30m by default) from the run's latest attempt, since each retry refreshes it. The row has no `ttl`, so DynamoDB never deletes it: a run's row is closed by its own execution, and one its execution left `RUNNING` only by the watchdog. An execution that fails in Evaluate, ValidationExhausted or CheckJob closes the row itself through `RecordInfraFailure` (`INFRA_FAILURE`, then `FAILED_FINAL`), so this check is the backstop, for example for an execution that timed out or was stopped, one that ended on `States.Runtime` or `States.DataLimitExceeded` (which a `States.ALL` Catch does not catch), a `RecordInfraFailure`, `CompleteTrigger` or `TriggerRetryExhausted` that failed through its retries, or a released evaluation whose lock delete kept failing. Triggers past their `staleAt` are considered timed-out Step Function executions. The watchdog transitions them to `FAILED_FINAL` status. It does not retry the job: retries start only from a run's CompleteTrigger, and a stale trigger has no run left to start one. With the watchdog stopped, a dead run stays `RUNNING`.

The index can lag the table, so the copy the watchdog reads can show `RUNNING` for a run that has just completed, been released or had its `staleAt` refreshed by a retry. Reading the row by key (a consistent read) before the publish leaves those alone; a failed read leaves the row for the next pass. The status write applies only while the row is still `RUNNING` with the `staleAt` that read returned. A run that changes between the read and the write (completed, released, reset by a rerun or refreshed) can still get `SFN_TIMEOUT`, but its row is not touched, and a released row is not recreated.

The status is set only after `SFN_TIMEOUT` is published. A failed publish leaves the row `RUNNING` with its `staleAt`, so the next pass sends the alert and closes the row. If the status write fails after a successful publish, the next pass sends `SFN_TIMEOUT` again. While a failed publish keeps a stale run `RUNNING`, a `RERUN_REQUEST` for that date is still refused as in progress, and the date is closed once a later pass publishes.

A `RUNNING` row of a dry-run pipeline belongs to a run that started before the switch to dry run, or to a retry or rerun of one. The watchdog closes it the same way.

### Event Format

```json
{
  "source": "interlock",
  "detail-type": "SFN_TIMEOUT",
  "detail": {
    "pipelineId": "silver-orders",
    "scheduleId": "stream",
    "date": "2026-03-01",
    "message": "step function timed out for silver-orders/stream/2026-03-01",
    "timestamp": "2026-03-01T12:30:00Z",
    "detail": {
      "source": "watchdog",
      "actionHint": "step function passed its stale deadline: check SFN execution history",
      "staleAt": "2026-03-01T12:25:00Z"
    },
    "criticality": "high",
    "summary": "HIGH silver-orders SFN_TIMEOUT 2026-03-01 key=silver-orders#2026-03-01#SFN_TIMEOUT",
    "problemKey": "silver-orders#2026-03-01#SFN_TIMEOUT"
  }
}
```

`staleAt` is the row's stale deadline in RFC3339 UTC.

## Missed Schedule Detection

For a cron pipeline the cron time is a start-by checkpoint, not a trigger. The watchdog checks each expected run date (a `RUN#` row, written by [run reconciliation](#run-reconciliation)) and alerts when the job has not started by the row's `startBy`. A `RUN#` row inside the dates the watchdog reads (8 days before to 7 days after today, UTC) whose key is not a run date stops run reconciliation for its pipeline, and each start-by, cutoff and SLA check whose read window holds the row, and alerts once (see [Unreadable RUN# Rows](#unreadable-run-rows)), while the other pipelines are still checked. A row outside those dates is not read.

### Algorithm

```
Load all pipeline configs (via config cache)

For each pipeline with schedule.cron that is not a dry run:
  List RUN# keys from 8 days before to 2 days after today (UTC), strongly
  consistent, so the rows run reconciliation just wrote are read
  (an unreadable row skips the pipeline and alerts once, see Unreadable
  RUN# Rows. A failed read is logged, skips the pipeline and fails the check)
  No keys → skip the pipeline

  For each key:
    Skip an excluded date
    No startBy in the row → the start-by the schedule gives the key, with
      schedule.period. None (the key is not expected) → log a WARN naming
      the pipeline and key, skip
    Now before startBy → skip

    Find TRIGGER#cron#<key> among the pipeline's TRIGGER#cron# rows in the
    same range, read with one consistent Query at the first key that gets here
    (a failed Query is logged and skips the pipeline's remaining keys)
    startedAt set, or status COMPLETED or FAILED_FINAL → started (skip)

    Marker SENSOR#schedule-missed-check#<key> present → already alerted (skip)
    Read TRIGGER#cron#<key> again by key; started as above → skip
    (a failed read is logged and the key waits for the next pass)
    Publish SCHEDULE_MISSED; on success, write the marker
```

### What Counts as Started

The orchestrator writes `startedAt` on the trigger row just before it launches the job, since a `lambda` job runs inside the launch call. If that write fails, the job is not launched and the `Trigger` state retries. A `RUNNING` row without `startedAt` is a run still evaluating its rules, so it has not started. `FAILED_FINAL`, including a launch whose retries ran out (`RETRY_EXHAUSTED`), already sent its own final alert, so it is not reported again. The marker makes the alert once per run date: later passes skip that date. It is written only after the publish succeeds, so a failed publish is retried on the next pass. It expires 31 days after it is written; the check reads `RUN#` keys from at most 8 days back, so an expired marker's key is no longer checked.

### Event Format

```json
{
  "source": "interlock",
  "detail-type": "SCHEDULE_MISSED",
  "detail": {
    "pipelineId": "gold-revenue",
    "scheduleId": "cron",
    "date": "2026-03-01",
    "message": "job for gold-revenue on 2026-03-01 has not started by 2026-03-02T09:00:00Z",
    "timestamp": "2026-03-02T09:10:00Z",
    "detail": {
      "source": "watchdog",
      "cron": "0 9 * * *",
      "startBy": "2026-03-02T09:00:00Z",
      "actionHint": "start-by time passed and the job has not started; the SLA is at risk"
    },
    "criticality": "high",
    "summary": "HIGH gold-revenue SCHEDULE_MISSED 2026-03-01 key=gold-revenue#2026-03-01#SCHEDULE_MISSED",
    "problemKey": "gold-revenue#2026-03-01#SCHEDULE_MISSED"
  }
}
```

## Run Reconciliation

The first check of each pass makes every loaded pipeline's `RUN#` rows, dry runs included, follow its schedule (see [Expected Run Dates](../../configuration/schedules/#expected-run-dates) for the row format and rules). For each pipeline it works out the expected runs from the config, reads the stored rows from 8 days before to 7 days after today (UTC) and the trigger rows under both schedule IDs over the same dates, all strongly consistent, and then:

- creates the row of an expected run whose start-by (or cutoff, without one) is still ahead, through 7 days after today. A run whose times have passed is never created.
- rewrites a row whose times or `scheduledFrom` differ from its expected run, and deletes a row the schedule has dropped while none of its times have passed.
- leaves a run that has started (a trigger row under either schedule ID, read again by key before a rewrite or delete) and a row whose times have all passed.

Each created, rewritten or deleted row is logged at INFO (`run row changed`, with `change`). One pipeline's failure is logged at ERROR and fails the check, while the others are still reconciled, and the pass then publishes one `WATCHDOG_DEGRADED` naming `run-reconciliation`. An unreadable row is reported as in [Unreadable RUN# Rows](#unreadable-run-rows), once however many checks read it.

Pipelines are taken in random order, within a time budget: half of the real time from the start of the pass to the Lambda deadline, 30 of the watchdog's 60 seconds, which leaves the other checks the rest. No pipeline starts after the budget, and one still running is cut off. A stop for the budget logs a WARN, `run reconciliation stopped for its time budget`, with `pipelinesLeft`, and is not an error, so Lambda does not retry the pass. The random order makes a later pass reach the pipelines left out. A pass whose own context ends first logs an ERROR and fails the check.

## Missing Post-Run Sensor Detection

For pipelines with `postRun` rules, the watchdog checks every completed run date, daily (`YYYY-MM-DD`) or hourly (`YYYY-MM-DDThh`), for a post-run sensor within a configurable grace period after job completion.

### Algorithm

```
Load all pipeline configs (via config cache)

For each pipeline with postRun rules, dry runs included:
  Query its TRIGGER#<schedule>#<date> rows from 8 days before today's UTC date
  through 2 days after it, hourly keys included
  For each row:
    Key not a valid execution date → skip (logged)
    Status not COMPLETED, or the date excluded by the calendar → skip
    No parseable completedAt → skip
    deadline = completedAt + sensorTimeout
    Before the deadline, or more than 24h after it → skip
    Marker SENSOR#postrun-check#<date> present → a post-run sensor arrived, or already alerted (skip)
    Publish POST_RUN_SENSOR_MISSING for the date
    On success, write the marker SENSOR#postrun-check#<date> with alerted
```

Arrival is the marker alone: the watchdog reads no sensors. The stream-router writes it when it handles a post-run rule's sensor for a `COMPLETED` date, so a rerun of that date (a drift rerun that resets `completedAt` included) gets no `POST_RUN_SENSOR_MISSING`. The date is the one the write's data names (`date`, and `hour` for an hourly run), plain rule key included: a post-run sensor without a valid `date` is reported as `SENSOR_INVALID` and records no marker, so its run date alerts. A write while the trigger row is `RUNNING` records nothing, so a sensor written only before completion alerts.

What is not checked: a date more than 8 days before or 2 days after the current UTC date, so neither a `sensorTimeout` long enough to put the deadline past that lookback nor a rerun or backfill of a date older than 8 days is checked (raise an issue if you need one); a date whose deadline passed more than 24 hours ago, so after a watchdog outage, dates whose deadline is more than 24 hours old at the first pass after recovery are skipped; trigger rows under the other schedule ID (a pipeline that changed between `cron` and `stream`); calendar-excluded dates and dates of a dry run that have not started. The watch window does not suppress the alert: it can come after the window has ended.

The marker makes the alert once per date. The watchdog writes it with `alerted` only after the publish succeeds, so a failed publish is retried on the next pass. The stream-router writes the same marker with `arrived` when a post-run rule's sensor is written for a `COMPLETED` date (inside the watch window or after it) under the rule's own key or its key with that date or hour, unless a marker is already there; a date with either marker is skipped. It expires 31 days after it is written, long after its date stops being checked.

### Configuration

The `sensorTimeout` field on `postRun` controls the grace period, counted from the trigger row's `completedAt`. Defaults to `"2h"` (2 hours).

```yaml
postRun:
  sensorTimeout: "2h"
  rules:
    - key: output-row-count
      check: gte
      field: count
      value: 1000
  driftField: count
```

### Event Format

```json
{
  "source": "interlock",
  "detail-type": "POST_RUN_SENSOR_MISSING",
  "detail": {
    "pipelineId": "silver-orders",
    "scheduleId": "stream",
    "date": "2026-03-01",
    "message": "post-run sensor missing for silver-orders on 2026-03-01",
    "timestamp": "2026-03-01T14:30:00Z",
    "detail": {
      "source": "watchdog",
      "sensorTimeout": "2h",
      "ruleKeys": "output-row-count",
      "completedAt": "2026-03-01T12:20:00Z",
      "actionHint": "post-run sensor data has not arrived within the expected timeout"
    },
    "criticality": "high",
    "summary": "HIGH silver-orders POST_RUN_SENSOR_MISSING 2026-03-01 key=silver-orders#2026-03-01#POST_RUN_SENSOR_MISSING",
    "problemKey": "silver-orders#2026-03-01#POST_RUN_SENSOR_MISSING"
  }
}
```

`sensorTimeout` is the configured value, empty when it is unset (the 2-hour default applies). `ruleKeys` lists the `postRun.rules` keys, separated by a comma and a space. `completedAt` is the trigger row's completion the timeout was counted from. The event's `date` is the trigger key, `YYYY-MM-DDThh` for an hourly run.

## Clearing Open Problems

The publisher opens a `PROBLEM#<date>#<type>` row for twelve event types (see [Control Table](../aws/#control-table)). Each pass that finds such rows reloads the pipeline configs and the mapping row, so a pipeline created or a level raised since the last load counts, and then deletes the rows whose problem has cleared or rolled over (see [Rollover](#rollover)) and sends an `ALERT_REMINDER` for each other row whose level's interval has passed since its last send (see [Reminders](../../reference/alerting/#reminders)). A row is deleted when its pipeline has no `CONFIG` row, its pipeline is a dry run and the date [has not started](../../guides/dry-run/#switching-a-live-pipeline-to-dry-run), its date is excluded by the pipeline's calendars, its pipeline's level has `reminder: none`, or its type is not one of the twelve. Otherwise the date's trigger row (`TRIGGER#<schedule>#<date>`) decides:

| Type | Cleared when |
|---|---|
| `SCHEDULE_MISSED` | the trigger row exists and the job started (`startedAt` set) or the row is no longer `RUNNING` |
| `IRREGULAR_SCHEDULE_MISSED` | the date is no longer in `schedule.include.dates`, or one of the date's trigger rows, hourly rows (`<date>T<hh>`) included, passes the `SCHEDULE_MISSED` test |
| `SENSOR_DEADLINE_EXPIRED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SFN_TIMEOUT`, `INFRA_FAILURE`, `JOB_OUTCOME_UNKNOWN` | the trigger row is `COMPLETED` (a rerun of the date succeeded) |
| `SLA_BREACH`, `RELATIVE_SLA_BREACH` | a run of the date succeeded: the trigger row has a `firstCompletedAt` or is `COMPLETED`, so a rerun that is `RUNNING` or `FAILED_FINAL` after a success clears it and a failed final run does not |
| `RUN_OVERDUE` | the run finished: the trigger row is `COMPLETED` or `FAILED_FINAL`, or, with no trigger row, the date's job log has a final result |
| `MANUAL_RERUN_REQUIRED` | the trigger row is not the `COMPLETED` row the event was raised for: another status (a rerun that is `RUNNING`), another `completedAt`, or no row |

What keeps a row:

- A pipeline whose `CONFIG` row exists but is rejected keeps all its rows until the config loads again, and they still remind, so a broken config push does not erase or silence open problems. Only a missing `CONFIG` row clears them.
- A trigger read that fails logs a warning and keeps the row, with no reminder that pass. A job log read that fails (for a `RUN_OVERDUE` with no trigger row) logs a warning and keeps the row, which still reminds when due.
- A mapping row that does not decode rejects every config that names a calendar, which keeps those rows, and every level counts as reminding, so no row is deleted for its level and every row reminds on every pass. A mapping read that fails fails the config load or the mapping load, and with it the check: that pass deletes and sends nothing.
- A row opened again after the pass read it (a `MANUAL_RERUN_REQUIRED` for a newer completion, say) has another `firstSeen`, and the delete leaves it.

Otherwise a row stays open until its problem clears or it rolls over. One whose problem cannot clear on its own and that has no later run to roll over at, such as the last include date, keeps reminding until a breaker row stops its reminders. A `STOP_REMINDERS#<date>#<type>` row under the pipeline's key, with the same date and type as the `PROBLEM#` row, makes the first pass that finds it publish `REMINDERS_STOPPED` (detail `problemType`, `firstSeen` and the row's `by` and `why` when set) in place of a reminder and set the problem row's `stoppedAt`; later passes send nothing for it. Once the breaker row is deleted, the next pass removes `stoppedAt` and reminds at once if the interval since the last reminder has passed. The check reads the problem rows from the [live index](../aws/#live-index), then the breaker rows of each pipeline with an open problem with one consistent Query of the pipeline's key, and ignores a breaker row with no open problem. The problem rows come from the index, which can lag the table for a short moment, so a pass can miss a problem opened just before it or see one deleted just before it; the reminder, stop and delete writes apply only while the row's `firstSeen` is the one read, so a deleted row is never written back. When the problem clears or rolls over, the pass deletes the breaker row and then the problem row, with no `REMINDERS_STOPPED` for a breaker row not yet applied. A failed `REMINDERS_STOPPED` publish fails the check and the next pass tries again; a failed breaker row delete fails the check and keeps the problem row, so the next pass tries both again. A breaker row that matched no open problem stays until someone deletes it or its `ttl` removes it, and it stops a later problem with the same key, which publishes `REMINDERS_STOPPED`. See [Stopping Reminders](../../guides/stopping-reminders/). A clear caused by setting the level's reminder to `none`, a calendar coming to exclude the date, switching the pipeline to dry run before the date starts or dropping an inclusion date is permanent: undoing the change does not bring the row back.

A failed read of the problem or breaker rows, config or mapping load, delete or reminder publish fails the check, and the watchdog publishes `WATCHDOG_DEGRADED`. The rows after a failed delete or publish are still checked.

### Rollover

A date problem that has not cleared ends when a later run of its pipeline reaches its start-by: a run whose key sorts after the problem's date and whose start-by falls after the row's `firstSeen`. The first pass at or after that start-by deletes the row, and its breaker row, and sends nothing. It logs `problem cleared` at INFO with `reason` `next start-by passed`, `nextRunKey` and `startBy`. A problem that cleared logs `reason` `resolved`. The runs come from the current config with its exclusions, so a Friday problem on a pipeline that excludes weekends reminds until Monday's start-by, and a daily problem on a schedule changed to hourly ends at the start-by of the first run of a later day, not at the next hour's, and only when that start-by falls after `firstSeen`. An include date with no `schedule.time` starts by its local midnight. A start-by at or before `firstSeen` does not count, so a problem raised late, for a rerun of last week's date for example, reminds until the first start-by after it opened. A `RUN#` row that cannot be read and a pipeline whose config is rejected never roll over. A `firstSeen` that does not parse or a schedule that cannot be read logs a warning, and the row keeps reminding. A late event-sink delivery after a rollover opens the row again with a new `firstSeen`, which reminds until the next start-by.

## Deployment

The watchdog Lambda is invoked by an EventBridge scheduled rule on the default event bus:

```
EventBridge rule (rate) → watchdog Lambda → DynamoDB (read configs, triggers)
                                          → EventBridge custom bus (publish events)
```

The watchdog reads from the control and joblog tables and writes only to the control table (`RUN#` rows, trigger status, dedup markers, released locks, deleted problem rows). It also starts executions during sensor-trigger reconciliation.

### IAM Permissions

| Action | Scope |
|---|---|
| DynamoDB read (GetItem, Query, etc.; no Scan) | Control and joblog tables + indexes |
| DynamoDB write (PutItem, UpdateItem, DeleteItem) | Control table only |
| Step Functions StartExecution | Pipeline state machine |
| EventBridge PutEvents | Custom event bus |

### Terraform Configuration

The watchdog schedule is configurable via the `watchdog_schedule` Terraform variable:

```hcl
variable "watchdog_schedule" {
  description = "EventBridge schedule expression for watchdog invocations"
  type        = string
  default     = "rate(5 minutes)"
}
```

SLA alerts go out on the first pass at or after their time, so the interval is how late one can be. Keep it well under 24 hours: a breach not sent within 24 hours of its time is never sent, and nothing checks the value against that limit (see [Deadline Evaluation](../../configuration/schedules/#deadline-evaluation)).

If the watchdog stops running (its rule is disabled or stalls, or invocations stop for any other reason), the `{env}-interlock-watchdog-heartbeat` alarm fires after about `watchdog_heartbeat_minutes` (default 15) with no invocation, and up to about 10 minutes more because of how CloudWatch evaluates missing data. It is a member of the `{env}-interlock-component-watchdog` composite alarm with the watchdog's `Errors` alarm, so a stalled or failing watchdog notifies once: the composite's `INFRA_ALARM` goes to Slack, and it pages the `critical` topics when they are set. With a `rate()` schedule the heartbeat must be at least twice the interval, or the plan fails; with `cron()`, set it above the longest gap between runs. See [CloudWatch Alarms](../../reference/alerting/#cloudwatch-alarms).

## Error Handling

Run reconciliation and the ten checks run independently in sequence. An error in any check does not prevent the remaining checks from running. Errors are collected into an aggregate error and returned to the Lambda runtime.

A `RUN#` row that cannot be read does not fail its check: it alerts once, as described below. When one or more checks fail for any other reason, the watchdog publishes a `WATCHDOG_DEGRADED` event to EventBridge on each pass, whose message lists the failed check names and whose detail carries `kind: check-failure` and `checks`, the same names as a list. Its `pipelineId` is empty, so the event-sink stores it under the PK `PIPELINE#`. The event-sink records it. It is not on the module's alert rule, and the rule `{environment}-interlock-alert-bad-run-row` sends `WATCHDOG_DEGRADED` to Slack only with `kind: bad-run-row`, so it does not reach Slack, but an event with no pipeline is `critical`, so it goes to the `critical` SNS topics when `alert_sns_topic_arns` sets them (see [Paging by Criticality](../../reference/alerting/#paging-by-criticality)). Add a rule on the bus only to route it to other targets. It has no `problemKey`, since it names no pipeline or date.

```json
{
  "source": "interlock",
  "detail-type": "WATCHDOG_DEGRADED",
  "detail": {
    "pipelineId": "",
    "message": "watchdog checks failed: stale-triggers, sla-alerts",
    "detail": {"kind": "check-failure", "checks": ["stale-triggers", "sla-alerts"]},
    "timestamp": "2026-03-01T12:30:00Z",
    "criticality": "critical",
    "summary": "CRITICAL interlock WATCHDOG_DEGRADED"
  }
}
```

### Unreadable RUN# Rows

A `RUN#` row the watchdog reads (8 days before to 7 days after today, UTC) cannot be read when its key is not `YYYY-MM-DD` or `YYYY-MM-DDThh`, a time attribute (`startBy`, `cutoffAt`, `slaWarningAt`, `slaBreachAt`) is not RFC3339, or an attribute has the wrong type. Run reconciliation and the start-by, cutoff and SLA alert checks (which read to 2 days after today) skip that pipeline until the row is fixed or deleted, and every unreadable row of the pipeline is reported, not only the first.

For each such row the watchdog opens a problem and publishes one `WATCHDOG_DEGRADED` for the pipeline, however many checks read the row and however many passes or Lambda retries follow. The rule `{environment}-interlock-alert-bad-run-row` sends it to the alert queue (Slack). It carries the pipeline's `criticality`, so it goes to the SNS topics of its level, and the event-sink records it with its detail:

- `kind`: `bad-run-row`
- `runKey`: the row key, quoted, cut to its first 64 bytes and marked with `...` when longer
- `reason`: `the key is not YYYY-MM-DD or YYYY-MM-DDThh`, `<attribute> is not RFC3339` or `an attribute has the wrong type`

Its `date` is `run-` and 16 hex digits of the key's SHA-256, since the key can hold any text, and its `problemKey` is `<pipeline>#run-<hex>#WATCHDOG_DEGRADED`. The problem row is `PROBLEM#run-<hex>#WATCHDOG_DEGRADED` under the pipeline, with the row key as stored in `runKey`. Each unreadable row is a problem of its own, so a pipeline with several gets one reminder per row. While it is open, `ALERT_REMINDER` repeats it at the interval of the pipeline's level, with the quoted key in its message and as `runKey` in its detail. The problem opens whatever the level, and a level whose reminder is `none` gets the one alert and no reminders. A `STOP_REMINDERS#run-<hex>#WATCHDOG_DEGRADED` row stops the reminders like any other (see [Clearing Open Problems](#clearing-open-problems)). The pass deletes the problem once a strongly consistent read finds the row gone or readable, or the pipeline's `CONFIG` row gone. A row that drops out of the dates the watchdog reads blocks no check, but its problem stays open and reminds until the row is deleted or fixed. A row that breaks again later alerts again.

A failed problem write fails the check that read the row and is reported as a check failure, as is any other error that check met beside the unreadable rows. A failed publish deletes the problem again, so the next pass sends the alert. One pass tries at most 20 rows whose problem is not open yet, counting the tries that fail, and logs a warning with how many rows it left untried. Later passes try those. A pass whose `RUN#` read for the pipeline fails sees none of its rows: the problem stays open and its first alert is not sent again. A read that fails while the pass checks whether the row is fixed is logged as a warning, and the problem stays open.

To delete the row by hand, take the key from the text of the Slack alert or reminder, or from `runKey` in the events table (strip the quotes and any escapes), or list the pipeline's `RUN#` rows:

```sh
aws dynamodb query --table-name <environment>-interlock-control \
  --key-condition-expression 'PK = :pk AND begins_with(SK, :run)' \
  --expression-attribute-values '{":pk": {"S": "PIPELINE#<pipeline>"}, ":run": {"S": "RUN#"}}' \
  --projection-expression SK

aws dynamodb delete-item --table-name <environment>-interlock-control \
  --key '{"PK": {"S": "PIPELINE#<pipeline>"}, "SK": {"S": "RUN#<runKey>"}}'
```

The next pass clears the problem, writes the pipeline's rows from its schedule again and checks the pipeline (see [Expected Run Dates](../../configuration/schedules/#expected-run-dates)).

## Relationship to Step Functions

The watchdog is **not** part of the Step Functions state machine. It runs on its own schedule precisely to detect cases where the Step Function _didn't_ start (missed schedules) or where it started but got stuck (stale triggers). This independence is fundamental to its role as a safety net.
