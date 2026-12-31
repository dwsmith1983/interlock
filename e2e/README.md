# End-to-end tests

The suite deploys every Lambda, the state machine and the tables to LocalStack
and drives them through real DynamoDB streams, Step Functions and EventBridge.
A mock server (`mock/`) serves the simulated clock every Lambda reads, the
HTTP job the pipelines launch and the Slack API the alert-dispatcher posts to.
`waitAlerts` reads a second target of the alert rule, `local-interlock-alerts-capture`.

## Running

```sh
make e2e
```

This builds the images, starts LocalStack, the mock and the harness with
`docker-compose.yml`, builds the Lambdas with `EXTRA_TAGS=e2e`, deploys them
with `deploy.py deploy --e2e`, runs `go test -tags e2e ./e2e/...`, streams the
compose services' logs as it goes and tears the stack down. It needs Docker and
nothing else. The Lambdas run in containers LocalStack starts, outside compose,
so when a test fails the harness prints the last 200 lines of each Lambda's
CloudWatch log group.

To run `make e2e` from inside a container, mount the host's Docker socket
(`/var/run/docker.sock`) into it, so compose can start sibling containers.

`make e2e` tears down on Ctrl-C too. If a run was killed harder than that,
remove the Lambda containers LocalStack started (they are not compose members),
then the stack:

```sh
docker rm -f $(docker ps -aq --filter network=interlock-e2e)
docker compose -f e2e/docker-compose.yml down -v --remove-orphans
```

CI runs the suite in the `E2E (LocalStack)` job of `ci.yml` when code changes,
and every night in `e2e-nightly.yml`. A failed nightly run emails only whoever
last changed that workflow, and GitHub pauses scheduled workflows after 60 days
without repository activity.

## Harness rules

- One stack and one clock for the whole run. The clock only moves forward.
- Each scenario uses its own pipeline ID and its own simulated day
  (`startDay` in `scenarios_test.go` moves to the next one).
  `TestScenarioStartByInDSTGap` instead moves the shared clock forward to
  the next New York spring-forward day, so later scenarios start after it.
- Scenarios run serially, never with `t.Parallel`. `make e2e` and CI run
  them in source order, without `-shuffle`, but do not depend on that order:
  read only your own pipeline's events, alerts and schedules.
- Wait for a run's effects by pipeline and run date: `waitEvents`,
  `waitAlerts` and `waitSNS` take the date and read that date's events,
  alerts and summaries with the dateless ones (such as a `SENSOR_INVALID`
  for a sensor with no date), so another date's alert can neither satisfy
  nor fail the wait. A bad RUN# row's `WATCHDOG_DEGRADED` carries its
  problem's date, `run-` and a digest of the row key, in place of a run date.
- The watchdog writes each pipeline's `RUN#` rows from its schedule, and
  creates only runs whose start-by (else cutoff) is still ahead. Run a
  watchdog pass before the times of the run date a scenario needs: a pass
  after them finds no row to check. `putRunDate` writes a row by hand, for a
  scenario about such a row.
- `putConfig` registers a cleanup that deletes every control table row of
  the pipeline (its `CONFIG`, `RUN#`, `TRIGGER#`, `PROBLEM#`, `SENSOR#` and
  other rows) when the test ends, so no later watchdog pass acts on them.
- `scenarioConfig` and `smokeConfig` set `schedule.period: current`: the
  cron fire on a date starts that date's run.
- Assert the order of events only when one causes the other. Otherwise
  assert the set and the exact counts: events stamped in the same simulated
  millisecond sort by type, then by content hash, which says nothing about
  which came first.
- Write a pipeline's config before the first invocation that reads it.
- The watchdog scans every pipeline, so a watchdog call also acts on the
  other scenarios' pipelines. `fireDueSchedules(t, pipeline)` fires only the
  given pipeline's schedules.
- The watchdog creates a date's SLA schedules once its warning is at most 6
  hours away on the simulated clock, so move the clock there before the
  `invokeWatchdog` that should create them.

## Adding a scenario

Add a top-level test to `scenarios_test.go`, or to a file of its own per
feature (as `relative_sla_test.go`, `watch_window_test.go` and
`inclusion_test.go` do):

1. `startDay(t)` for a fresh day, and a pipeline ID no other test uses.
2. `putConfig` (start from `scenarioConfig`), queue mock outcomes with
   `POST /jobs/<id>/outcome` if the launch should be rejected, then write the
   sensor.
3. Report the job's result. A 2xx from the mock only means the launch was
   accepted; the run stays RUNNING until its JOB# row appears. `waitLaunch`
   returns the run ID a launch carried (`X-Interlock-Run-Id`) and `reportJob`
   writes the row the job would write (`success`, `fail` or `timeout`).
4. Wait for the effects with `waitCompleted`, `waitEvents`, `waitAlerts`
   and `waitSNS`, then check `assertLaunches` and `assertTriggerStatus`.

Use `advanceTo` to move the clock, `invokeWatchdog` for the watchdog's
EventBridge rule and `fireDueSchedules` for EventBridge Scheduler. Read the
code path first and assert the exact values it produces.

## What it cannot catch

- IAM. LocalStack Community does not enforce it: the missing watchdog
  `DeleteItem` permission fixed in #92 would have passed.
- The real EventBridge Scheduler. LocalStack Community has none, so no
  scheduled SLA alert fires on its own. A DynamoDB table stands in for it
  and only records the schedules; `fireDueSchedules` invokes sla-monitor for
  the due ones, so a scheduled `SLA_WARNING` or `SLA_BREACH` arrives only in
  a scenario that calls it.
- The SLA schedule DLQ. `TestScenarioSLAMet` checks that every schedule the
  watchdog records names the queue and a maximum event age of one hour, but
  Scheduler's delivery and retries, its sends to the DLQ, the sla-monitor's
  on-failure destination and the roles' SQS and KMS permissions do not run:
  deploy.py gives the watchdog a queue ARN and creates no queue.
- The event-sink delivery DLQ. deploy.py creates the queue and gives the
  sink rule's target its DLQ and one-hour retry policy, but LocalStack 3.7.2
  logs an event it could not hand to the function and drops it, without
  sending it to the target's DLQ. Not run: a real delivery failure, the
  queue's policy, KMS, and the `cw-alarm-log` target, since the e2e deploy
  has no alarm rules.
- CloudWatch alarms, the component composite alarms among them. deploy.py
  creates no alarms and no alarm rules, and LocalStack stores a composite
  alarm without evaluating its rule, so which alarms notify, and how often,
  is checked only by `terraform test`.
- Glue, EMR, EMR Serverless, Airflow and Databricks request shapes. Only
  the HTTP, `lambda` and `step-function` triggers run; the `lambda` job is
  interlock's own orchestrator called with a mode it rejects, so the
  function error path runs but a successful function does not, and the
  `step-function` job is a one-state machine the scenario creates (a Pass
  state, or a Wait state the test stops).
- Terraform. `deploy.py` deploys the stack.
- Terraform's `filter_criteria` drifting from deploy.py's copy. The e2e deploy
  sets the stream mapping filters from that copy, so the filters themselves run.
- DynamoDB TTL. It is off, and would run on the real clock rather than the
  simulated one. The watch-window scenarios check that Interlock's own rows
  (`first-sensor-arrival#`, `postrun-baseline#`, the `postrun-check#`
  arrival marker, the `data-drift` rerun request) carry a `ttl` 31 days past
  the simulated write time, but e2e does not show DynamoDB deleting them, the
  stream router skipping the REMOVE record an expiry sends, or that Terraform
  turns TTL on for the control table.
- Part of the post-run arrival marker. `TestScenarioDriftWatchWindow` checks
  that the first post-run write after completion (inside the window, with
  drift) leaves `postrun-check#<date>` with `arrived`, and that the write
  before the run left none. Not run: the marker from a write after the window,
  from a first write that seeds the baseline, for an hourly date, an
  `alerted` marker left in place, and a key naming another period writing no
  marker. Unit tests cover these.
- Part of `POST_RUN_SENSOR_MISSING`. `TestScenarioPostRunSensorMissing`
  completes a T+1 daily pipeline and an hourly one with no post-run sensor,
  and a T+1 one whose per-period post-run sensor (with `date`) is written
  after completion. A watchdog pass before the 2h deadline alerts nothing;
  past it, one pass publishes one `POST_RUN_SENSOR_MISSING` for each of the
  first two, for its trigger key, with the `alerted` marker and the own-row
  `ttl`, none for the third, and a second pass adds nothing. Not run: the
  24-hour limit after the deadline, the 8-day lookback, calendar-excluded
  dates, a drift rerun after the arrival, and a failed publish being
  retried. Unit tests cover these.
- Part of `job.maxRetries`. `TestScenarioRerunIgnoresPreviousFailure` covers
  one CompleteTrigger retry (a reported `fail`, `maxRetries: 1`, a `-r1`
  retry that then succeeds) and `TestScenarioRetriesExhausted` the
  `RETRY_EXHAUSTED` path when both attempts fail.
  `TestScenarioSLAWarningDuringRetry` fires the SLA warning while the
  `-r1` retry polls (trigger row `RUNNING`, newest job row the first
  attempt's `fail`) and expects `SLA_WARNING`, then `SLA_MET` once the
  retry succeeds. `TestScenarioLambdaFunctionError` covers a `PERMANENT`
  failure: a `lambda` function error writes a `PERMANENT` `fail` row, the
  Trigger state does not retry it, and `maxCodeRetries: 0` (with
  `maxRetries: 1`) ends the run with `RETRY_EXHAUSTED`. Not run:
  - the full wait before a retry (60 s): `RETRY_DELAY_MAX_SECONDS` cuts it to
    5 s;
  - a `PERMANENT` failure that is retried under `maxCodeRetries`;
  - a late `fail` row, written after its execution ended (reported as
    `JOB_FAILED`, starts nothing).

  The retry scenario covers the Step Functions Trigger retry.
- Part of a cancelled job. `TestScenarioJobCancelled` stops a `step-function`
  job parked in a Wait state, with `maxRetries: 1`: one launch, one
  `JOB_CANCELLED` (Slack and the `critical` SNS topic), no `JOB_FAILED`, no
  `RETRY_EXHAUSTED`, no `-r1` execution and the trigger row `FAILED_FINAL`.
  A `RERUN_REQUEST` then launches the job again and the date completes. Not
  run: the Glue, EMR, EMR Serverless and Databricks mappings to `CANCELLED`,
  an HTTP job writing `category: CANCELLED`, and the dry-run report. Unit
  tests cover these.
- Part of a job that runs past its poll window. `TestScenarioJobRunsPastPollWindow`
  runs a `step-function` job that waits 120 s, with `jobPollWindowSeconds: 60`
  and `maxRetries: 1`: one `JOB_RUNNING_LONG` (Slack only) while the job still
  runs, then its success, with `JOB_COMPLETED`, the trigger row `COMPLETED`,
  one job execution, no `JOB_FAILED` and no `-r1` execution. Not run: a late
  failure, a status call failing past the window, the interval reaching the
  900 s cap and a failed `JOB_RUNNING_LONG` publish, which unit tests cover,
  and the execution timeout as the hard stop. The watchdog tests and
  `TestScenarioStaleTrigger` cover that stop: the watchdog closes the stale
  `RUNNING` row with `SFN_TIMEOUT`.
- Part of an unknown job outcome. `TestScenarioOutcomeUnknown` seeds a
  `FAILED_FINAL` trigger row and writes the run's `fail` row with category
  `OUTCOME_UNKNOWN`: one `JOB_OUTCOME_UNKNOWN` (Slack and the `critical` SNS
  topic), no `JOB_FAILED`, its `PROBLEM#` row, one `ALERT_REMINDER` on a
  watchdog pass 10m30s after the row opened, and the row deleted once the trigger row is
  `COMPLETED`. Not run: the orchestrator writing that row (the `lambda` wait
  running out, a Glue or EMR launch with an unknown result, an attempt that
  finds the row already written) and the dry-run report. Unit tests cover
  these.
- Part of `SENSOR_INVALID`. `TestScenarioSensorWithoutDate` writes a passing
  trigger sensor with no `date`: no trigger row, no launch, one
  `SENSOR_INVALID` (Slack and the `critical` SNS topic) and its marker row. A
  second dateless write adds none, and a watchdog pass starts nothing. A
  dated write then starts the run, which completes, and a dateless post-run
  sensor is reported under its post-run rule key with no post-run verdict.
  Not run: the marker expiring after 24 hours (TTL is off), a bad `date` or
  `hour`, a dry-run pipeline, and a failed publish clearing the marker. Unit
  tests cover these.
- Part of rule sensor dates. `TestScenarioRuleSensorOtherDate` writes a
  validation rule sensor with no `date` (one `SENSOR_INVALID`, role `rule`),
  then dated the day before the run: the run starts, but after three
  readiness checks there is no `VALIDATION_PASSED` and no launch. A write for
  the run's date then passes, and the job launches and completes. Not run: an
  hourly run, a dry-run pipeline, post-run rules and the post-run baseline
  reading only sensors for the run, and the evaluation log line. Unit tests
  cover these.
- Part of `job.maxAutoRerunAge`. `TestScenarioManualRerunRequired` writes a
  trigger sensor twice, 90 minutes after the 06:00 start, with a 2h watch window
  and a 1h age: `LATE_DATA_ARRIVAL` and `MANUAL_RERUN_REQUIRED`, then only
  `LATE_DATA_ARRIVAL`, no rerun request and no second launch; a manual
  `RERUN_REQUEST` then launches run 2. The watch-window scenarios rewrite the
  trigger sensor and the post-run sensor twice after the window:
  `MANUAL_RERUN_REQUIRED` (`late-data` or `data-drift`, blocked by
  `postRun.watchWindow`), then nothing for the second write. Not run: drift past
  the age inside the window (`MANUAL_RERUN_REQUIRED` in place of
  `POST_RUN_DRIFT`), since it would use up the drift scenario's after-window
  alert for that completion and needs a scenario of its own; and an automatic
  request written before the age but handled after it (the stream-router's
  re-check, which publishes `MANUAL_RERUN_REQUIRED` with
  `source: rerun-request`): placing a request between the age and its handling
  would need another clock hook. Unit tests cover both. The scenario also checks
  that `MANUAL_RERUN_REQUIRED` reaches the alert queue once. Not run: the
  alert's Slack text and its broadcast into the date's thread (see Slack
  delivery below), and the Terraform alert rule itself (`deploy.py` keeps its
  own copy of the list). Unit tests cover these.
- Part of `job.maxDriftReruns`. `TestScenarioDriftWatchWindow` leaves it
  unset (2): two drifts rerun the job, the third publishes and alerts
  `MANUAL_RERUN_REQUIRED` (blocked by `job.maxDriftReruns`) with no
  `POST_RUN_DRIFT`, request or `RERUN_REJECTED`, and drift after a manual
  rerun's window alerts it again. Not run: late data over the budget, the
  request-side check, and a spent budget on a date whose last run failed.
  Unit tests cover these.
- Part of `RUN_OVERDUE`. `TestScenarioRunOverdue` gives two pipelines the
  08:00 deadline. One meets it at 06:00 (`SLA_MET`), and late data at 07:00
  starts a rerun of the date, which keeps that verdict. The other starts at
  06:00 and has no verdict yet. At 08:35 a watchdog pass publishes one
  `RUN_OVERDUE` for the rerun, with its `startedAt`, `overdueAfter`
  (`1h30m0s`) and `overdueAt`, and none for the other run, which is past its
  overdue time but under its SLA. A second pass adds none, and once both runs
  complete the events still hold one `RUN_OVERDUE`, for the rerun. Not run:
  Slack and SNS delivery (no route sends `RUN_OVERDUE` yet), its reminders,
  the problem clearing when the run finishes, a run whose `sla` was removed,
  a relative SLA, a calendar-excluded date and a failed publish being
  retried. Unit tests cover all of these but delivery.
- Part of one SLA verdict per date. In `TestScenarioSLAVerdictFirstRun` the
  06:00 watchdog pass writes the date's `RUN#` row and creates the warning and
  breach entries. A first run meets its 08:00 deadline (`SLA_MET`) and its
  cancel step deletes both. Late data at 07:30 starts a rerun; a watchdog
  pass while it is `RUNNING` creates no entry for the date, and at 08:30
  nothing is due to fire. The rerun completes after the breach, and a manual
  `RERUN_REQUEST` runs the date a third time: no `SLA_WARNING` or
  `SLA_BREACH` in the events or alerts, and the trigger row ends with
  `slaVerdict` `SLA_MET` and with `firstCompletedAt` still the first run's
  completion time while `completedAt` holds the third run's. Not run: a drift rerun, a relative SLA rerun, a
  first run that failed before the breach (its rerun is judged), a failed
  verdict write and the sla-monitor's `UpdateItem` permission. Unit tests
  cover these but the permission, which `make tf-test` checks. With no entry
  left for the date, the 08:30 check never invokes fire-alert, so its
  suppression for a date with a verdict is covered only by
  `TestSLAFireAlert_DateWithVerdict`.
  LocalStack cannot hit on demand the race where late data or drift starts a
  rerun between a run's completion and its cancel step, so judging `SLA_MET`
  by the run's own status is covered by `TestSLACancel_JudgedByRunStatus` and
  `TestASL_EveryRouteToCancelSLAPassesRunStatus`. Every run that ends at
  CompleteTrigger without starting a retry goes through `SetRunStatus`;
  `SetRunStatusFailedFinal`, after the trigger runs out of launch attempts, is
  not run.
- Part of the check a scheduled SLA alert makes when it fires.
  `TestScenarioSLAAlertChecksRun` lets four pipelines' warnings go out, then
  deletes one's `RUN#` row, switches one to dry run before it starts, and
  starts a third before switching it to dry run. The breach schedules of the
  first two fire and publish nothing. The run in progress and the untouched
  pipeline each get `SLA_BREACH`, published and alerted. Not run: a run whose
  trigger row is under the other schedule ID, an hourly date, a `RUN#` row
  that does not read, and a failed config, trigger or `RUN#` read (each
  alerts). Unit tests cover these.
- Part of the SLA times a started run keeps. `TestScenarioSLAFromRunRow`
  starts two runs more than 6 hours before their warning, then moves one
  pipeline's `sla.deadline` later and removes the other's `sla`. The pass at
  the lead creates both entries at the `RUN#` row's times, with the row's
  `breachAt` and the config's `deadline` text (none without `sla`), and both
  breaches fire then as `SLA_BREACH`. Not run: a row written by hand, a row
  with no SLA times, a run not started losing its entries when `sla` is
  removed, an hourly date and a failed `RUN#` read. Unit tests cover these.
- Part of the SLA verdict a started run gets from its `RUN#` row.
  `TestScenarioSLAVerdictFromRunRow` starts a run whose row holds a 16:00
  breach, then sets the config's `sla.deadlineDayOffset` to 1, with the
  cutoff a day later so the config stays valid. The job completes at 17:00,
  which the cancel input's deadline with the new offset would judge met, and
  the verdict is `SLA_BREACH` with the row's 16:00 `breachAt`. Not run: a
  rerun after a deadline change, a row with no SLA times, a row written by
  hand or that does not read, a relative SLA beside a row, and a failed
  `RUN#` read. Unit tests in `TestSLACancel_RunRow` cover these.
  `TestScenarioSLAVerdictAfterSLARemoved` fails a run with a 16:00 breach on
  its row, removes `sla` and reruns the date. The 09:00 watchdog pass creates
  both entries at the row's times, and the rerun's cancel step, with empty
  `sla` fields in its input, deletes them and publishes `SLA_MET` with the row's
  `breachAt`. `TestScenarioRerunIgnoresPreviousFailure`, with no `sla`, runs
  `CancelSLASchedules` and gets no SLA event. Not run: the CompleteTrigger
  failure path, a row with no SLA times or one that does not read, a relative
  SLA removed before a rerun, and the absence of the sla-monitor's WARN, which
  the harness cannot read. Unit tests in `TestSLACancel_InputWithoutSLA` cover
  the rows.
- Part of the switch to dry run while a run goes on.
  `TestScenarioStartedRunStaysReal` switches a pipeline whose job is running,
  then fails the job: `JOB_FAILED` alerts, and the retry launches and
  completes. Not run: a rerun request, a relative SLA alert, new SLA schedules
  and a reminder for such a date, a date closed at its cutoff, a trigger row
  under the other schedule ID and failed reads. Unit tests cover these.
  `TestScenarioCompletedRunStaysReal` switches a pipeline after its run
  completed, then writes a post-run sensor that drifts: `POST_RUN_DRIFT`
  alerts, and the drift rerun launches and completes. Not run: late data, a
  missing post-run sensor and a trigger sensor for a date started under the
  other schedule ID. Unit tests cover these.
- Part of relative SLA alerts by success time. `TestScenarioRelativeSLAWarning`
  checks the `RELATIVE_SLA_BREACH` of a date whose evaluation keeps
  restarting (`status` `RUNNING`, `source` `watchdog` and its action hint), and
  `TestScenarioRelativeSLAFailedDate` fails a run before its 12:00 breach: the
  11:31, 12:01 and 12:10 passes publish one `RELATIVE_SLA_WARNING` and one
  `RELATIVE_SLA_BREACH` with `status` `FAILED_FINAL`. Not run: a success
  exactly at the breach, a rerun after a success in time, a publish that
  fails and is retried, and failed marker or trigger reads. Unit tests cover
  these.
- Part of the dry-run SLA projection. `TestScenarioDryRunRelativeSLA`
  projects a relative SLA (`maxDuration` 2h) for a dry run whose rules pass
  on the first trigger write (`met`, the recorded first sensor arrival equal
  to the trigger time) and one whose second rule's sensor arrives 3h later
  (`breach`), checks that the arrival is in `dry-run-first-sensor-arrival#`
  and not the live row, and checks the `deadline`, `marginSeconds` and
  `sensorArrivalAt` of `DRY_RUN_SLA_PROJECTION` and the verdict in
  `DRY_RUN_COMPLETED`. Not run: a `deadline` projection, both SLAs set, an
  hourly date, a write after the cutoff or a failed write (trigger time
  used), a failed read or an unparsable arrival (`n/a`), and a watchdog pass
  after the switch to live (no relative SLA alert). Unit tests cover these.
- Part of shared calendars. `TestScenarioSharedCalendar` writes the mapping
  row, then a pipeline whose calendar covers the day gets one
  `PIPELINE_EXCLUDED`, no launch and no `SCHEDULE_MISSED` from a watchdog
  pass after its cron time (in which a pipeline naming no calendar is
  reported missed). A pipeline whose calendar misses the day fails once and
  the orchestrator's failure retry, which resolves the calendar from its
  config cache, runs it again. Not run: a mapping change or delete reaching a
  warm cache (the stream-router's invalidation, the 5-minute TTL in the
  orchestrator and watchdog), an unknown calendar, and the sla-monitor's
  calendar check. Unit tests cover the invalidation, the TTL, the unknown
  calendar and the sla-monitor check.
- Part of reminders. The harness writes all four levels (`24h`, non-critical
  `none`), as Terraform does; `TestScenarioReminders` sets `critical` to `10m`
  and checks one reminder (events, alerts and critical SNS queues). It then
  writes a breaker row (`STOP_REMINDERS#<date>#SCHEDULE_MISSED` with `by`) and
  checks `REMINDERS_STOPPED` with `by` on the same queues, no reminder 10
  minutes later with one due, one reminder once the row is deleted, and none
  after the run starts. Not run: `rerun in progress`, other types and levels,
  the grace and failures, a breaker row deleted with its cleared problem, the
  console steps of the Stopping Reminders guide and real SNS delivery. Unit
  tests cover all but the last two.
- Part of `CONFIG_INVALID`. `TestScenarioBadConfigIsolated` writes rows
  with a bad pipeline ID, an unknown job type, an unknown time zone and no
  schedule (neither `schedule.cron` nor `schedule.include`), with a malformed
  row beside them: each is reported once per marker period and never
  launches, while a good pipeline in the same table runs. Not run: the other
  validation rules, which unit tests cover.
- Part of a `RUN#` row whose key is not a run date. `TestScenarioBadRunKey`
  writes one pipeline a row for its date plus `x`, after the pass that wrote
  both pipelines' rows, and leaves the other healthy. Both miss their
  start-by. The healthy pipeline gets its `SCHEDULE_MISSED`, and the other
  one `WATCHDOG_DEGRADED` with `kind: bad-run-row` and the quoted key, an open
  problem and one Slack post naming the key. The next pass sends no second
  alert. Once the row is deleted, the pass after clears the problem and
  alerts the start-by. e2e runs run reconciliation and the start-by check
  with a bad key, which alert it once: the cutoff and SLA scheduling checks
  with one, a failed `RUN#` read and the reminders are covered by unit tests
  only. e2e does not check that a `WATCHDOG_DEGRADED` check failure stays out
  of Slack: the Terraform tests pin both rule patterns. Not run either:
  Lambda's retries of a failed pass, since the harness invokes the watchdog
  synchronously.
- Part of the `RUN#` rows the watchdog writes. `TestScenarioScheduleChange`
  runs a daily cron on the default `schedule.period` (`previous`): the first
  pass writes the rows, a cron change moves the start-by of the run not
  started while the completed run's row keeps its time, `SCHEDULE_MISSED` for
  a date comes at the next day's cron time, and a job that starts after it
  completes with no second alert. Not run: the time budget and its WARN, a
  row deleted because the schedule dropped its date, the SLA schedules a
  rewrite or delete removes, hourly crons, include dates, and a row written
  by hand that a pass rewrites. Unit tests cover these.
- Part of Slack delivery. `TestScenarioSlackThreads` checks one post per alert
  with its text, token and channel, a date's second alert replying in its
  thread, and dateless `CONFIG_INVALID` alerts sharing a thread of their own,
  replies shown in the channel. `TestScenarioSlackRateLimited` has the mock
  refuse one post with 429 `ratelimited` and `Retry-After: 10`: the alert is
  posted once on a later try, at least about 10 s after the refusal.
  `TestScenarioSlackDLQ` has it refuse every post (500 and `invalid_auth` in
  turn): the alert reaches `local-interlock-alert-dlq` after 10 tries, none
  posted, and no thread row is saved. The e2e deploy caps the wait between
  tries at 2 s (`E2E_ALERT_RETRY_MAX_SECONDS`, read only by an e2e build), so
  the real waits of 60 s doubling to 15 minutes, their jitter and the
  `Retry-After` limit of an hour are left to unit tests. Not run: real Slack,
  a token from Secrets Manager, IAM, KMS, a channel change.
- Part of the event-sink's failure destination. `TestScenarioEventSinkFailure`
  puts an event on the bus whose `timestamp` is not a time, which the sink
  cannot decode: after Lambda's three tries it reaches
  `local-interlock-event-sink-dlq` with `RetriesExhausted` and an invoke count
  of 3, and nothing is written to the events table. The compose file sets
  LocalStack's `LAMBDA_RETRY_BASE_DELAY` to 1 s (60 s by default), so the
  retries come 1 s and 2 s apart instead of 1 and 2 minutes. Not run: a write
  that fails once and succeeds on a retry (no input makes the sink fail only
  sometimes), the 6 hour maximum event age, and the IAM `sqs:SendMessage` the
  sink's role needs on the DLQ.
- Part of SNS routing. The e2e deploy has topics for `critical` and `high`,
  each delivering raw to its own queue,
  `local-interlock-sns-capture-{critical,high}`. `waitSNS(t, level, ...)`
  reads one level's queue, filtered by the pipeline ID and date in each
  summary, so a rule wired to the other level's topic fails. The unmapped
  pipeline of `TestScenarioRetriesExhausted` routes as `critical`: two
  `JOB_FAILED` and one `RETRY_EXHAUSTED` summary, word for word, and nothing
  on `high`.
  `TestScenarioSharedCalendar` expects the `high` sentinel's
  `SCHEDULE_MISSED` summary on `high` only, nothing on either queue for a
  pipeline mapped `non-critical` (whose `JOB_FAILED` reaches the alerts
  queue), and nothing for a `PIPELINE_EXCLUDED`, which is not an SNS type.
  Not run: delivery to a
  pager, phone or email; topic policies and the queue policy (LocalStack
  Community does not enforce them); the Terraform rules themselves
  (`deploy.py` keeps its own copy, and `deploy/sns_types_test.go` checks its
  type list); CloudWatch alarm actions on the critical topics; the rules'
  `FailedInvocations` alarms; and a `low` topic.
