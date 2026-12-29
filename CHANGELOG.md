# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Upgrading

The job poll window (`job.jobPollWindowSeconds`) is an alert point, not a timeout: the hard stop for a long job is the execution timeout, `sfn_timeout_seconds`. Apply the module so the alert rule matches `JOB_RUNNING_LONG`, and add it to any EventBridge rule of your own that sends Slack warnings. The same apply adds the rule `{environment}-interlock-alert-bad-run-row`, which sends `WATCHDOG_DEGRADED` to Slack when `detail.kind` is `bad-run-row`.

Make every validation rule sensor row carry the run's `date` in `data`, and `hour` when it is written once per hour of an hourly run, as trigger and post-run sensors already do. A rule sensor without a valid `date`, or dated for another run, does not count, and a dateless one publishes `SENSOR_INVALID`. Stamp the date the data is for, not the day it is written (data for March 10 written on March 11 carries `2026-03-10`), and write a sensor that is not tied to one run, such as a reference table freshness check, again with each run's `date`, or its rule fails for that run.

Stop writing `RUN#` rows: the watchdog writes them from each pipeline's schedule. Its first pass rewrites the rows you wrote to the schedule and deletes those the schedule does not hold, for runs that have not started and have a time still ahead. Rows of started runs stay as they are. With the default `schedule.period: previous`, a cron pipeline's start-by and `SCHEDULE_MISSED` move one period later than before: the run for date D is expected by the cron time on D+1, so an `0 8 * * *` run for 2026-03-10 is due by 08:00 on 2026-03-11. Set `schedule.period: current` to keep the old timing, the cron time on the run date itself. A date whose times passed before the first pass gets no row, so write no backfill rows for it either.

Under `schedule.period: previous`, a cutoff on the run date falls before the start-by on the next day, which closes the date with `SENSOR_DEADLINE_EXPIRED` before its start-by, and the first pass can do so for the day before the deploy. Move the cutoff after the start-by with `cutoffDayOffset`, or set `period: current`.

Give every pipeline a `schedule.cron`, or `schedule.include` dates if it runs only on chosen dates, before deploying: a config with neither is rejected as `CONFIG_INVALID` and stops running. A pipeline that gains a cron gets schedule ID `cron` in place of `stream`, so its new trigger rows, execution names, SLA schedule names and events carry `cron`. Finish or close its open runs first, since a `RERUN_REQUEST` for an earlier date has to be written under the schedule ID the config now gives.

### Changed

- **The sla-monitor judges a run's SLA verdict by its `RUN#` row.** When a run ends, the cancel step compares it with the `slaWarningAt` and `slaBreachAt` on its row, so a run whose `sla.deadline` or `deadlineDayOffset` changed after it started, or a rerun started after such a change, is judged against the times the run was scheduled with. An execution whose input has no `sla` (one started after `sla` was removed) skips the cancel step and gets no verdict. A row with no SLA times gives no verdict, with a WARN when the execution input still carries a deadline for that date. The verdict's `breachAt` is the row's, and its `deadline` and `timezone` text the input's. No row, a row written by hand (no `scheduledFrom`) or a row that cannot be read (with a WARN) uses the input's deadline and the config's `deadlineDayOffset` as before, and a relative SLA is judged as before. A failed `RUN#` read fails the step, which retries. A fire-alert whose `RUN#` row cannot be read logs a WARN and alerts. Before, the verdict came from the execution input and the current config.
- **The watchdog schedules SLA alerts at the times on the run's `RUN#` row.** A run that started keeps its warning and breach after `sla.deadline` changes or `sla` is removed, also when its Scheduler entries are created after the change. Runs not started follow the config, and removing `sla` deletes their entries. The alert's `breachAt` is the row's, and its `deadline` and `timezone` text the config's, none without `sla`. A row written by hand (no `scheduledFrom`) still takes its times from the config. The watchdog reads the `RUN#` rows of every pipeline for this, one Query per pipeline and pass for those without `sla`. Before, the entries were made at the current config's times, or not at all once `sla` was gone.
- **The watchdog's cutoff close, sensor self-heal and include start-by read the run's `RUN#` row.** A run keeps the cutoff and start-by it was scheduled with after a config change. A row written by hand (no `scheduledFrom`) or a date with no row uses the config, and so does every date of a pipeline whose rows cannot be read, with a WARN. `SENSOR_DEADLINE_EXPIRED` shows the config's `cutoff` text beside the run's `cutoffAt`. The stream-router and orchestrator still read the config cutoff, so near a moved cutoff whichever writes the date's trigger row first decides. Before, the watchdog computed these times from the current config.
- **The watchdog writes each pipeline's `RUN#` rows on every pass.** Run reconciliation, the first check of each pass, creates the row of each expected run whose start-by (or cutoff) is still ahead, through 7 days after today (UTC), with its `startBy`, `cutoffAt`, SLA times and `scheduledFrom`. It rewrites a row whose times differ from the schedule, a row written by hand among them, and deletes one the schedule dropped while none of its times have passed, deleting the run's SLA schedules first. A started run's row and one whose times have all passed are left alone. Dry runs are reconciled too. It takes at most half of the pass's time, in random pipeline order, and logs a WARN with the pipelines left when it stops for that budget. The start-by check reads `startBy` from the row, so `schedule.period` sets which run a cron fire is the start-by of. A row with no `startBy` is checked at the start-by the schedule gives its key, and one whose key the schedule does not expect is logged as a WARN and skipped. The start-by, SLA scheduling and cutoff checks read the rows strongly consistent, so a run rewritten or deleted in the same pass is seen as it stands. A changed SLA deadline moves the Scheduler entries of runs not started. Before, users wrote the rows, the start-by was always the cron's first fire on the run date, and existing entries kept their old times.
- **Every pipeline needs a schedule (breaking).** A config with neither `schedule.cron` nor `schedule.include` is rejected as `CONFIG_INVALID` with `schedule.cron or schedule.include is required: Interlock watches each run against its expected times`. The cron is each run's start-by time and starts nothing itself: runs still start from a trigger sensor. Adding a cron turns on the pipeline's start-by check, which publishes `SCHEDULE_MISSED` for a run date with a `RUN#` row when no run started by its start-by. `sla.maxDuration` works with either. Before, a pipeline could leave both out and run with schedule ID `stream` and no expected times.
- **New `schedule.order` field, and `schedule.order` and `schedule.period` values are checked (breaking).** `order` is `linear` (the default) or `concurrent`, and Interlock validates it without acting on it yet. `period` is `previous` (the default) or `current`. Any other value of either is rejected as `CONFIG_INVALID`, naming the field.
- **A job still running when its poll window passes is polled on, not relaunched.** The run publishes `JOB_RUNNING_LONG` once (yellow, Slack only, detail `runId` and `pollWindowSeconds`) and keeps polling the same run, the wait between polls doubling from the job check interval up to 900 seconds (an interval already at 900 or more keeps its value). The job's own result (`success`, `fail`, or a `timeout` it reports itself) then goes to CompleteTrigger as any result does, so a late failure is retried under `maxRetries` or `maxCodeRetries`. At the execution timeout the watchdog ends the date with `SFN_TIMEOUT`. Before, the closed window wrote a `timeout` row with no category, which CompleteTrigger read as `TRANSIENT` and retried with a new run ID while the first job could still be running, and a status call or job row write that kept failing ended the same way. The orchestrator mode `job-poll-exhausted` is replaced by `job-running-long`.
- **A validation rule counts a sensor only for its own run date.** A rule sensor whose `data` has no valid `date`, or names another run, is dropped before validation rules, post-run rules or a dry run evaluate, and before the post-run baseline is captured. The date parts must match, and the hours too when both the sensor and the run carry one, so a daily sensor counts for every hour of its day. The evaluation logs `rule sensor not dated for this run` with the sensor key, its date (or `missing` or `invalid`) and the run date, unless the run's own sensor for that rule is there too. The stream-router reports a rule sensor write with a missing or bad `date` or `hour` as `SENSOR_INVALID` with role `rule`, once a day per rule key and defect. Before, a sensor left over from an earlier run, or one with no date at all, passed a rule for any run.
- **`validation.ParseCron` moved to `schedule.ParseCron`.** It is in the new `pkg/schedule` package, together with the run time helpers `StartByTime`, `ResolveCutoffTime`, `ResolveSLADate`, `SLADeadlineFitsDate` and `ResolveTimezone`.
- **A `RUN#` row that cannot be read alerts once for its pipeline.** A row inside the dates the watchdog reads (8 days before to 7 days after today, UTC) whose key is not `YYYY-MM-DD` or `YYYY-MM-DDThh`, or whose time attribute is not RFC3339, stops run reconciliation for that pipeline, and each start-by, cutoff and SLA scheduling check whose read window holds the row, until the row is fixed or deleted by hand. Each such row gets one `WATCHDOG_DEGRADED` for the pipeline, detail `kind: bad-run-row`, the quoted and cut `runKey` and `reason`, sent to Slack and to the SNS topics of the pipeline's level, and opens a problem that reminds at the level's interval and clears once the row reads or is gone. One pass tries at most 20 such rows whose problem is not open yet, and later passes try the rest. A failed `RUN#` read fails those checks, even beside unreadable rows, and the watchdog publishes `WATCHDOG_DEGRADED` with no pipeline and `kind: check-failure` on each pass, as for any failed check. The other pipelines are still checked. Before, a malformed key was skipped with a warning and a failed read was only logged.
- **The watchdog IAM role gains `scheduler:DeleteSchedule` on the SLA schedule group**, to delete the SLA schedules of a run whose `RUN#` row it rewrites or deletes.

### Fixed

- **A daily run whose cron time falls in a spring-forward gap keeps its run.** Schedule times are wall-clock times that move with DST: a cron time, include `schedule.time` or SLA deadline that does not exist that day falls at the end of the gap (02:30 in New York on its spring-forward day is 03:00 EDT), and one in the repeated fall-back hour at its first occurrence. A missing local hour has no hourly run, and an hourly run skips cron fires inside a gap. The repeated hour's fires count once, for the key of that hour, in zones east of UTC too. An hourly `:MM` deadline on a DST day follows the same rule: the repeated hour's run breaches at minute MM after its whole period, and a deadline whose wall time is skipped falls at the gap's end. The include dates are sorted before a run's `scheduledFrom` hash, so their order does not change it. Before, the gap day of a daily cron had no expected run and no start-by check, an include `schedule.time` or a deadline in the gap fell at the wrong instant, and in zones east of UTC the first pass through the repeated hour counted for the hour before it, so that hour's own run started at its second pass.
- **A failed rerun request write or alert in the stream-router was only logged.** When the `late-data` or `data-drift` rerun request could not be written, or `LATE_DATA_ARRIVAL`, `POST_RUN_DRIFT`, `POST_RUN_FAILED`, `MANUAL_RERUN_REQUIRED` or `RERUN_REJECTED` could not be published, the record still counted as handled, so the date was never healed or nobody heard about it. The record fails and the stream retries it. None of these follows a start in the same record, so a retry can repeat an event but never starts a run twice. A record that keeps failing repeats what its earlier tries published, such as `LATE_DATA_ARRIVAL`, `POST_RUN_DRIFT` or `MANUAL_RERUN_REQUIRED`, up to four times (the first try and 3 retries) before it goes to the stream DLQ, whose alarm fires. The later records of its batch are tried again with it and can repeat their events too. Publishes after a start (`JOB_TRIGGERED`, `RERUN_ACCEPTED`) and informational events stay logged.
- **A problem row the publisher could not write was never opened.** The event then went out but nothing reminded. A published event whose publisher tried to open its row carries `problem: true`, and the event-sink opens the row too when it writes the event, keeping a row that is already open. A failed write fails the delivery, which Lambda retries twice before the event goes to the event-sink DLQ. The event-sink needs `CONTROL_TABLE` and `PutItem` on the control table, both set by the module.
- **A scheduled SLA alert went out for a dry run that had not started and for a run no longer expected.** An `SLA_WARNING` or `SLA_BREACH` entry keeps its time once created, and the sla-monitor published it even if the pipeline had since been switched to dry run or the date's `RUN#` row was gone. It reads the run before it publishes, and sends nothing for a dry run that has not started, or for a date with no `RUN#` row and no trigger row. A run that started before the switch to dry run still alerts. A failed read does not hold the alert back. Keep the `ttl` of a `RUN#` row you write past its breach time.
- **A started run lost its alerts, retries, reruns and post-run checks when its pipeline was switched to dry run.** A started run writes production data, so `dryRun` applies only to a date that has not started: one with no `TRIGGER#` row that is `RUNNING` or `COMPLETED` or has a `startedAt`. A failed job of a started run publishes `JOB_FAILED` and is retried, a `RERUN_REQUEST` starts a real run instead of publishing `DRY_RUN_WOULD_RERUN`, its SLA warnings and breaches are sent, and its open problems keep reminding. Late data, post-run rules, drift reruns and `POST_RUN_SENSOR_MISSING` work as for a live run, and a trigger sensor for such a date never takes a trigger lock. A retry or rerun uses the config as it is then, test target included. A `RERUN_REQUEST` for a run in progress publishes `RERUN_REJECTED` in place of `DRY_RUN_RERUN_REJECTED` with the reason `run in progress`. No job is launched until its start is recorded: a failed `startedAt` write was only logged for every type other than `glue` and `emr`, so a run that then failed looked as if it had never started. The `Trigger` state retries the attempt, and the date ends with `RETRY_EXHAUSTED` when every attempt fails.

## [0.12.1] - 2026-12-17

### Upgrading from 0.12.0

Apply the module with `ref` set to `v0.12.1` and the Lambda binaries built from the same tag. The apply adds `JOB_CANCELLED`, `JOB_OUTCOME_UNKNOWN` and `SENSOR_INVALID` to the alert and SNS rules. Before it:

1. Make every trigger and post-run sensor row carry `date` (a `YYYY-MM-DD` or `YYYYMMDD` string), and `hour` (a string `00` to `23`) for an hourly run only. A row without a valid `date`, or with an `hour` in another form (a number, or `7` for `07`), starts nothing and publishes `SENSOR_INVALID`. This reverses 0.12.0 upgrade note 13.
2. Add `JOB_CANCELLED` and `JOB_OUTCOME_UNKNOWN` to any EventBridge rule or event consumer of your own that matches `JOB_FAILED`, and handle `SENSOR_INVALID` there too. A cancelled job (Glue `STOPPED`, Step Functions `ABORTED` and the others under Added) ends the date without a retry, so relaunch it with a `RERUN_REQUEST`.
3. Run `step-function` jobs on Standard state machines, since Express ones do not deduplicate the execution name. For `airflow` jobs, an `allowed_run_id_pattern` narrower than the default must allow `A-Za-z0-9_-`.
4. Make `lambda` functions and `http` endpoints do their work once per run ID: a retried start can reach them twice.

### Added

- **`JOB_CANCELLED` event and `CANCELLED` failure category.** A job row with category `CANCELLED` publishes `JOB_CANCELLED` in place of `JOB_FAILED`, sent once to Slack (red) and to the SNS topics of the pipeline's level, with no reminders. Glue `STOPPED`, an EMR step `CANCELLED`, EMR Serverless `CANCELLED`, Step Functions `ABORTED` and Databricks `CANCELED` report it, and an `http` job reports a cancel by writing `fail` with category `CANCELLED`. EMR also cancels a step after an earlier step failed or the cluster ended, and EMR Serverless cancels a run at its execution timeout (720 minutes by default), so the messages for those two name those causes. An EMR step in `INTERRUPTED` stays `TRANSIENT`. Add `JOB_CANCELLED` to any EventBridge rule of your own that matches `JOB_FAILED`.
- **`SENSOR_INVALID` event.** A trigger sensor that passes its condition, or a post-run rule's sensor, whose `data` names no valid run date publishes `SENSOR_INVALID` with no date, sent to Slack (red, one thread per pipeline and UTC day) and to the SNS topics of the pipeline's level, with no reminders. Detail carries `sensorKey`, `role` (`trigger` or `post-run`) and `reason`, and the reason names a `date` stored as a DynamoDB Number. A marker row `SENSOR_INVALID#<rule key>#<missing-date, bad-date or bad-hour>` with a 24 h TTL reports each defect of a rule key once a day, including keys written once per period. Add `SENSOR_INVALID` to any EventBridge rule of your own that matches `CONFIG_INVALID`.

### Changed

- **A sensor row with no valid run date starts nothing.** The run date comes from the row's `date` (a `YYYY-MM-DD` or `YYYYMMDD` string) and `hour` (a string `00` to `23`, optional, empty counts as absent) only, never from the clock. A row without `date`, with a `date` in another form or stored as a number, or with a present `hour` in another form is rejected: no trigger lock, no execution, no late-data check, no post-run check, and `SENSOR_INVALID` reports it. Before, a missing or bad `date` took the current UTC date and a bad `hour` was dropped, so the row started or checked a date nobody named. The watchdog's sensor-trigger reconciliation skips such a row with an info log, so a dateless passing sensor starts no new day's run. Upgrading: put `date` (and `hour` for an hourly run) in every trigger and post-run sensor your writers send, plain keys and keys written once per period alike. This reverses 0.12.0 upgrade note 13, which let a post-run sensor for the current UTC date leave `date` out.
- **A cancelled job ends the date without a retry.** CompleteTrigger sets `FAILED_FINAL` for a `CANCELLED` row whatever `maxRetries` and `maxCodeRetries` allow, and publishes no `RETRY_EXHAUSTED`. A `RERUN_REQUEST` runs the date again under `maxManualReruns`. A dry-run pipeline reports `DRY_RUN_RETRY_EXHAUSTED` with `reason: cancelled`. Before, these states were `TRANSIENT` and retried under `maxRetries`.
- **A job whose outcome is unknown publishes `JOB_OUTCOME_UNKNOWN` and reminds.** A job row with category `OUTCOME_UNKNOWN` (a `lambda` job still running at the end of the orchestrator's wait, or a `glue` or `emr` launch whose result is unknown) publishes `JOB_OUTCOME_UNKNOWN` in place of `JOB_FAILED`, with the message `job outcome unknown for <pipeline>, not retried: check whether the job ran, then rerun the date or stop the reminders`. It goes to Slack (red) and to the SNS topics of the pipeline's level, and it opens a problem that reminds at the level's interval until a run of the date completes or a `STOP_REMINDERS#` row stops it. A late `success` row for the same run does not clear it. Before, `JOB_FAILED` paged once and nothing reminded while the job might have run twice or not at all. An orchestrator attempt that finds the run's `OUTCOME_UNKNOWN` row already written, because the attempt before it lost its result, writes no second row, so the alert goes out once. A dry-run pipeline reports `DRY_RUN_RETRY_EXHAUSTED` with `reason: outcome unknown` for such a row, where it reported `DRY_RUN_WOULD_RETRY` before. Add `JOB_OUTCOME_UNKNOWN` to any EventBridge rule of your own that matches `JOB_FAILED`.

### Fixed

- **A Trigger retry could start a `step-function` or `airflow` job twice.** When the orchestrator stopped or a start response was lost after the service took the request, the retry started a second execution or DAG run. The run ID is sent as the execution name and as the `dag_run_id`, so a second start of the same run gets the first one back: Step Functions returns its ARN or `ExecutionAlreadyExists`, and Airflow answers `409`, which both count as launched. Name deduplication holds on Standard state machines only, not Express. An Airflow `allowed_run_id_pattern` narrower than the default must allow `A-Za-z0-9_-`. `lambda` functions, like `http` endpoints, should do their work once per run ID.
- **A Trigger retry could launch a `glue` or `emr` job twice.** `StartJobRun` and `AddJobFlowSteps` take no idempotency token, and a launch that timed out, lost its connection, got a 5xx or was cut short by the orchestrator stopping returned an error, so the Trigger state launched again (and the AWS SDK had already resent it up to twice). The call makes one attempt. Before it, the trigger row records the run as `launching`, and a mark that cannot be written stops the launch. A refusal (throttling, access denied, validation, a missing job or cluster, too many concurrent runs) clears the mark and is retried by the Trigger state only, with its waits and `trigger_max_attempts`, not by the SDK's own quick retries. Any other failure writes a `fail` row with category `OUTCOME_UNKNOWN`, so `JOB_OUTCOME_UNKNOWN` alerts and the date ends `FAILED_FINAL` without a retry, and an attempt that finds its own run's mark ends the same way without launching. Check the job's runs or the cluster's steps before a `RERUN_REQUEST`. LocalStack runs neither Glue nor EMR, so unit tests cover it.
- **A polled job result that could not be written ended the run without its row.** When CheckJob saw a finished job but the job log write failed, it logged a warning and still ended the poll. The date then had no `JOB_COMPLETED`, `JOB_FAILED` or `JOB_CANCELLED`, and CompleteTrigger read the missing category as `TRANSIENT`, so a cancelled job could be relaunched. CheckJob reports no result in that case, and the next poll checks the job again and writes the row, repeating until `jobPollWindowSeconds` closes.
- **A Glue run in `EXPIRED` was polled as running.** The status check read `EXPIRED` as still running until `jobPollWindowSeconds` closed, then handled the date as a poll timeout. It is reported as failed (`TRANSIENT`, message `EXPIRED`) at the next poll. LocalStack does not run Glue, so unit tests cover it.

## [0.12.0] - 2026-12-16

### Upgrading from 0.11.0

Pipeline configs and the mapping file ship with `terraform apply`, so edit them before or with the apply. The module call changes in the first group fail `terraform plan` until they are made. A pipeline config that fails the new validation is rejected as `CONFIG_INVALID`, and that pipeline stops running until it is fixed.

**Change the module call.**

1. Replace `kms_key_arn = "<arn>"` with `kms_key = { arn = "<arn>" }` and `sns_alarm_topic_arn = "<arn>"` with `alert_sns_topic_arns = { critical = ["<arn>"] }`. Either old argument fails the plan. `kms_key.arn` must be a key ARN, not an alias ARN or a key ID. With a customer key, add the EventBridge statement from Encryption in the Terraform deployment docs to the key policy, or alerts never reach the alert queue and events the event-sink did not get are dropped instead of reaching its delivery DLQ. Alarms notify the `critical` topics on `ALARM` only, with no `OK` message, and each level's problem events go to that level's topics. Each topic's policy must let `events.amazonaws.com` publish, and a `critical` topic `cloudwatch.amazonaws.com` too. What a service may not publish is dropped, and for EventBridge the `{env}-interlock-rule-sns_<level>-failed-invocations` alarm fires.
2. Remove `calendars_path` and set `mapping_file` to a YAML file that gives every pipeline a level under `pipelines`, such as `pipelines: { orders-daily: { criticality: high } }`. Either one left as it was fails the plan, the second with `pipeline <id> has no criticality level; add it to the mapping file`. Shared skip calendars go under the file's `calendars` and are named in `schedule.exclude.calendars`. The keys `exclude.holidays` and `schedule.calendar` were never read, so move their dates there or to `exclude.dates`.
3. Check a `rate()` `watchdog_schedule` against two limits: its interval may not exceed the shortest reminder of a level some pipeline uses (`10m` for `critical` unless `levels` sets another), and `watchdog_heartbeat_minutes` (default 15, a multiple of 5 from 10 to 1440) must be at least twice the interval. Either one broken fails the plan. Shorten the interval, or raise the heartbeat or the reminder. The default `rate(5 minutes)` passes both, and a `cron()` schedule is not checked.
4. With `enable_emr_serverless_trigger`, set `emr_serverless_execution_role_arns` to the IAM roles your job runs execute under. Keep `events_table_ttl_days` at 1 or more, and list only state machine, alias or version ARNs in `sfn_trigger_arns`. Each of these fails the plan otherwise.

**Edit pipeline files.**

5. Set `job.type` on every pipeline (`job.type is required`), and fix `job.config` until it passes the config check, or the config is rejected. A key the job type does not have (`dag_id` for `dagId`), an empty required field, an `http` `method` that is not upper case and an `airflow` `apiVersion` other than 2 or 3 are refused. An `emr-serverless` job needs `executionRoleArn` and `entryPoint`, and a `--par_day` or `--par_hour` in its `entryPointArguments` needs a value after it. An `airflow` `url` and a `databricks` `workspaceUrl` need the `https` scheme and a host, with no query, fragment or user info, and an `http` `url` may not hold user info (send credentials in `headers`). A `databricks` `jobId` must be the numeric ID of an existing job, quoted as a string. Define `par_day` and `par_hour` as job-level parameters of that job, since every run sends them with `arguments` as `job_parameters`.
6. Give every pipeline `schedule.trigger` with a `cutoff`, or the config is rejected. With `sla.deadline`, the cutoff may not fall before the SLA breach time on any of four dates across the year. Under a daily cutoff, hourly sensors need `cutoffDayOffset` 1 or more, or the date's later hours are closed with `SENSOR_DEADLINE_EXPIRED`.
7. Give `sla.deadline` a positive `expectedDuration`, and write the deadline as `HH:MM` with a two-digit hour or as `:MM`. An `sla` block needs `deadline` or `maxDuration`, and `maxDuration` must be positive. `sla.critical` is ignored, as the level comes from the mapping file.
8. Keep `schedule.evaluation.window` and `interval` to whole seconds of at least `1s`, the interval no longer than the window, and the window to at most 1000 evaluations. The window plus the job poll window plus the longest retry wait (60 seconds at the defaults, 15 minutes from 5 retries up, none with `maxRetries` and `maxCodeRetries` both 0) must fit `sfn_timeout_seconds`. Raise the timeout or shorten a window if it does not.
9. Check trigger conditions and rules. The operator must be `exists`, `equals`, `gt`, `gte`, `lt`, `lte` or `age_lt`, a threshold a number, an `age_lt` value a Go duration (`24h`, not `1d`), and `equals` needs a value. Each needs a key, and every operator but `exists` a field. A key may not contain `#` or be one of Interlock's own row names (such as `postrun-baseline`). `validation.trigger` must be `ALL` or `ANY`, with rules for `ANY`. `schedule.time` must be `HH:MM` and is allowed only with `schedule.include`.
10. List excluded dates by run date. A sensor naming an excluded run date starts nothing, wherever the work happens. Under T+1, list the date before a holiday to skip the run that lands on it, or that run goes ahead and the holiday's own run date is skipped.
11. Set `job.maxDriftReruns: 1` to keep one automatic drift or late-data rerun per date, since the default is 2. With a `postRun.watchWindow` over `120h`, set `job.maxAutoRerunAge` up to the window, or late data and drift past `120h` publish `MANUAL_RERUN_REQUIRED` instead of rerunning.

**Change rows, jobs and event consumers.**

12. Before the apply, rewrite every existing `CONFIG` row written outside Terraform with the string attribute `live = CONFIG`, and add the attribute to the tooling that writes them. Rows Terraform writes get it from the apply. A row left without it stops being loaded after the apply, so its pipeline is neither triggered nor watched, and nothing is published for it until the row is written again, when the stream-router reports it as `CONFIG_INVALID`.
13. Put `date` in every post-run sensor written for a run date other than the current UTC date, and both `date` and `hour` in every post-run sensor of an hourly pipeline. A post-run sensor without them counts for the current UTC date as a daily run, so the run it was meant for records no arrival and alerts `POST_RUN_SENSOR_MISSING`.
14. Write each trigger and post-run sensor under its key or `<key>#<period>` (such as `orders#2026-03-10`). A sensor matches a key only as one of those two, so a row that merely starts with the key, such as `orders-count` next to `orders`, stops starting runs, counting as late data or acting as that post-run sensor.
15. Check what each job receives. A `step-function` execution input and `emr` step arguments gain `par_day` and, for hourly dates, `par_hour`, replacing a configured key of that name, and an `emr-serverless` job gets them as entry point arguments. A `lambda` job without `payload`, or an `airflow` job without `body`, receives the run object (`par_day`, `par_hour` for hourly dates, `pipelineId`, `scheduleId`, `date`, `runId`) in place of an empty event or `conf`. `${INTERLOCK_PIPELINE_ID}`, `${INTERLOCK_SCHEDULE_ID}`, `${INTERLOCK_DATE}` and `${INTERLOCK_RUN_ID}` in a payload or body expand to the run's values, not to environment variables of those names, and the plan or the orchestrator's cold start fails when `orchestrator_env` or the trigger secret sets one.
16. Move a `lambda` job that runs longer than about 100 seconds to a `step-function` trigger. The orchestrator stops waiting 15 seconds before its own deadline and records `OUTCOME_UNKNOWN`, which is never retried, so the date ends `FAILED_FINAL` while the function keeps running.
17. Update readers of the events table and event rules, or they break or match nothing. The events table sort key is `{tsMillis}#{eventType}#{hash}`, so a read by exact key or a split of the key breaks, while a query on a range of milliseconds works as before. Rows written before the upgrade keep the old key until their TTL removes them. Read late data and rerun rejections there as `LATE_DATA_ARRIVAL` and `RERUN_REJECTED`, since the stream-router writes no more `late-data-arrival` or `rerun-rejected` rows to the joblog table. `SFN_TIMEOUT` carries `staleAt` in place of `ttlExpired`. Drift past `job.maxAutoRerunAge` or with the drift rerun budget spent publishes `MANUAL_RERUN_REQUIRED`, not `POST_RUN_DRIFT` or `RERUN_REJECTED` (`drift rerun limit exceeded`), and `POST_RUN_DRIFT_INFLIGHT` is gone. A `RERUN_REQUEST` for a date with no trigger row gets `RERUN_REJECTED` instead of `INFRA_FAILURE`. The sla-monitor rejects the `schedule`, `reconcile` and `calculate` modes.

**Build and apply.**

18. Set the module `source` to `?ref=v0.12.0` and build `dist_path` with `deploy/build.sh` from the same tag, so the module and the Lambda binaries match, then run `terraform apply` while no runs are in flight. An execution the 0.11.0 stream-router or watchdog starts on the new state machine fails at its first state. A trigger row written by 0.11.0 has no `live` attribute, so the stale-trigger check never sees it: a run that dies sends no `SFN_TIMEOUT`, and its row stays `RUNNING` until DynamoDB deletes it at its old `ttl`. A run in flight at the apply that then retries a failed job loses that `ttl` without gaining `live`. If the retry's execution dies, nothing closes the row: it stays `RUNNING` with no `SFN_TIMEOUT`, and every `RERUN_REQUEST` for the date is rejected as in progress until you set it `FAILED_FINAL` by hand.
19. Check the plan for what the apply adds: the `live` index on the control table and `live` on the `CONFIG` rows Terraform manages, the SLA schedule, event-sink and event-sink delivery DLQs with their depth alarms, the watchdog heartbeat alarm, a `FailedInvocations` alarm for each alert and SNS rule, and the four component composite alarms, which take over the alarm actions of their members. A composite whose member is already in `ALARM` notifies the `critical` topics as soon as it is created.
20. LocalStack only: restart and redeploy the stack (`make -f deploy/localstack/Makefile localstack-down localstack-up localstack-deploy`). The deploy keeps an existing control table, which has no `live` index, so no config loads, and a LocalStack started by the 0.11.0 `localstack-up` has no Docker socket, `localstack` alias or `sns` service.

**After the apply.**

21. Optional: delete the `SENSOR#` rows Interlock wrote before the upgrade (`schedule-missed-check#`, `irregular-missed-check#`, `postrun-check#`, `relative-sla-warning-check#`, `relative-sla-breach-check#`, `first-sensor-arrival#` and `postrun-baseline#`) and its old `late-data` and `data-drift` `RERUN_REQUEST#` rows. They have no `ttl`, so they stay, and every evaluation reads the `SENSOR#` ones with the pipeline's other sensor rows.

### Added

- **One fault notifies once per component.** Four CloudWatch composite alarms group the alarms that clear by themselves: `{env}-interlock-component-stream` (stream-router `Errors` and iterator age), `-execution` (orchestrator `Errors` and Step Functions failures), `-watchdog` (watchdog `Errors` and heartbeat) and `-alerting` (alert-dispatcher `Errors` and every `rule-<rule>-failed-invocations` alarm). The members lose their alarm actions; each composite notifies the `critical` topics on `ALARM`, and its state reason names the member that changed. The DLQ depth alarms, which stay in `ALARM` until the queue is drained, and the sla-monitor and event-sink `Errors` alarms notify alone. The `cw-alarm-alert` rule sends Slack only the composites and those alarms, while `cw-alarm-log` still writes every alarm change to the events table. A second member going to `ALARM` while its composite is already in `ALARM` sends nothing new. Each composite costs about 0.50 USD a month. A first deploy may page once from the watchdog composite before the watchdog's first run. The LocalStack e2e run creates no alarms; `terraform test` checks the grouping, the actions and the Slack rule.
- **Events EventBridge could not hand to the event-sink go to a dead-letter queue.** Both rules that feed the event-sink (`all-events` and `cw-alarm-log`) send such an event to the new `{env}-interlock-event-sink-delivery-dlq` (14 days, encrypted like the alert queues) instead of dropping it with only a `FailedInvocations` count: after up to an hour of retries for a retryable error such as throttling, at once for one retrying cannot fix, such as a missing invoke permission. Its queue policy lets EventBridge send only for those two rules, and the `{env}-interlock-dlq-sink_delivery-depth` alarm fires like the other DLQ alarms. With `kms_key`, the EventBridge statement the key policy already needs covers this queue. See Undelivered Events for the message attributes and how to replay. The LocalStack deploy sets the DLQ and retry policy on the sink target, but LocalStack drops an undeliverable event instead of sending it to the queue, so e2e does not run the delivery path.
- **SLA alerts that were never published go to a dead-letter queue.** Each SLA warning and breach schedule names the new `{env}-interlock-sla-schedule-dlq` (14 days, encrypted like the stream DLQs) and a retry policy with a maximum event age of one hour, so Scheduler stops retrying an invoke after an hour and sends the alert to the queue. The sla-monitor's on-failure destination sends an alert the function failed on every try to the same queue. Its `{env}-interlock-dlq-sla_schedule-depth` alarm fires like the other DLQ alarms. The watchdog, which creates the schedules, needs the new `SLA_SCHEDULE_DLQ_ARN` env var to start. The Scheduler role and the sla-monitor role get `sqs:SendMessage` on the queue, and with `kms_key` the Scheduler role also gets `kms:Decrypt` and `kms:GenerateDataKey` through SQS. Schedules created before the upgrade keep their old target, with no DLQ, until they fire. See Undelivered SLA Alerts for the two message shapes and how to replay. The LocalStack e2e run checks that every schedule the watchdog creates names the queue and the one-hour age; Scheduler delivery, retries, DLQ sends and the role permissions are not run there.
- **A breaker row stops one open problem's reminders.** An engineer writes `PK=PIPELINE#<id>`, `SK=STOP_REMINDERS#<date>#<type>` (the date and type of the alert's `problemKey`) with optional `by`, `why` and `ttl` to the control table. The next watchdog pass publishes `REMINDERS_STOPPED` in place of the reminder, with `problemType`, `firstSeen` and the row's `by` and `why`, and sets the problem row's `stoppedAt`; later passes send nothing for it. Its `summary` and `problemKey` are the problem's: `CRITICAL orders-daily SCHEDULE_MISSED 2026-11-30 (reminders stopped by jsmith) key=orders-daily#2026-11-30#SCHEDULE_MISSED`. It goes to Slack as a reply in the date's thread with an info icon and, as the 16th SNS type, to the topics of its level. Deleting the row resumes the reminders on the next pass, at once if the interval has passed. The watchdog reads a pipeline's breaker rows with one consistent Query of its key when the pipeline has an open problem, and deletes a breaker row, then its problem row, when the problem clears; a failed breaker delete keeps the problem row for the next pass. A row that matched no open problem stays until deleted or expired and stops a later problem with the same key, announced by `REMINDERS_STOPPED`. A failed publish is retried on the next pass and marks the watchdog degraded. See the new Stopping Reminders guide. The LocalStack e2e run checks the stop (events, alert queue and critical SNS queue), no reminder while stopped and one after the row is deleted; it does not run the console steps or real SNS delivery.
- **The watchdog reminds about open problems by criticality.** Each pass sends `ALERT_REMINDER` for an open `PROBLEM#` row once its level's `reminder` interval, less a minute of grace for passes that land early, has passed since the last alert or reminder, then sets the row's `lastSent` and adds 1 to its `count`. The reminder carries the problem's pipeline, schedule and date, and `problemType`, `firstSeen`, `openFor` (whole minutes, such as `1h30m`), `reminder` (1 for the first) and `rerunInProgress: true` when a date's `SENSOR_DEADLINE_EXPIRED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SFN_TIMEOUT` or `INFRA_FAILURE` has a `RUNNING` trigger row. Its `summary` and `problemKey` are the problem's: `CRITICAL orders-daily SCHEDULE_MISSED 2026-11-30 (open 10m, reminder 1) key=orders-daily#2026-11-30#SCHEDULE_MISSED`. It goes to Slack and, as the 15th SNS type, to the topics of its level. A level missing from the mapping row reminds on every pass, with a warning; a failed mapping read sends nothing and marks the watchdog degraded. A rejected config still reminds. A failed publish keeps the row for the next pass and marks the watchdog degraded; a failed row update is logged and may repeat the reminder. The LocalStack e2e run checks one reminder of a critical `SCHEDULE_MISSED` in events, on the alert queue and on the critical SNS queue, none before the interval, and none after the run starts.
- **Open problems are recorded in the control table.** When the stream-router, orchestrator, sla-monitor or watchdog publishes `MANUAL_RERUN_REQUIRED`, `SCHEDULE_MISSED`, `IRREGULAR_SCHEDULE_MISSED`, `SENSOR_DEADLINE_EXPIRED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SLA_BREACH`, `RELATIVE_SLA_BREACH`, `SFN_TIMEOUT` or `INFRA_FAILURE` for a pipeline and date whose level's reminder is not `none`, it first writes `PK=PIPELINE#<id>`, `SK=PROBLEM#<date>#<type>` with `schedule`, `firstSeen`, `lastSent`, `count` and, for a manual rerun, the `completedAt` it was raised for. A later event of the same problem keeps the row, and a `MANUAL_RERUN_REQUIRED` for another completion replaces it. The rows have no `ttl`. A failed write logs a warning and the event still goes out. The sla-monitor role gets `dynamodb:PutItem` on the control table for these rows. The LocalStack e2e run checks the `SCHEDULE_MISSED` and `INFRA_FAILURE` rows; IAM is not enforced there.
- **The watchdog deletes open problems once they clear.** A new `reminders` check reads the `PROBLEM#` rows from the control table's `live` index on each pass, reloads the configs and the mapping row when there are any, and deletes a row when its pipeline has no `CONFIG` row or is a dry run, a calendar excludes its date, its level's reminder is `none`, or the date's trigger row shows the problem is over: a missed start once the job started or the row left `RUNNING` (for `IRREGULAR_SCHEDULE_MISSED`, any of the date's daily or hourly trigger rows, or the date dropped from `schedule.include.dates`), a cutoff expiry, exhausted retries or validation, an `SFN_TIMEOUT` or an `INFRA_FAILURE` once a run of the date `COMPLETED`, an SLA breach once the run finished, and a manual rerun once the row is no longer the completion it was raised for. A rejected config keeps its pipeline's rows, and a row opened again during the pass is not deleted. A failed trigger read keeps the row; a failed problem read, config load or delete marks the watchdog degraded. The LocalStack e2e run checks that the `SCHEDULE_MISSED` row goes after the late run.
- **Problem events go to SNS topics by criticality.** `alert_sns_topic_arns` maps each level (`critical`, `high`, `low`, `non-critical`) to up to 5 SNS topic ARNs. For each level with topics the module adds a rule `{env}-interlock-sns-<level>` on the Interlock bus matching that `detail.criticality` and the problem types `JOB_FAILED`, `INFRA_FAILURE`, `SFN_TIMEOUT`, `POST_RUN_FAILED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SCHEDULE_MISSED`, `IRREGULAR_SCHEDULE_MISSED`, `SENSOR_DEADLINE_EXPIRED`, `SLA_BREACH`, `RELATIVE_SLA_BREACH`, `MANUAL_RERUN_REQUIRED`, `CONFIG_INVALID`, `WATCHDOG_DEGRADED`, `ALERT_REMINDER` and `REMINDERS_STOPPED`, with each topic as a target sent the event's `summary` line. `POST_RUN_DRIFT` stays Slack only. Each rule has a `FailedInvocations` alarm, which fires when a topic policy refuses EventBridge. CloudWatch alarms notify the `critical` topics on `ALARM`, once per component (above), and no topic on `OK`. Slack still gets every level. Each topic's policy must let `events.amazonaws.com` (and for `critical`, `cloudwatch.amazonaws.com`) publish. The LocalStack e2e run creates no SNS rules, and delivery to a pager, phone or email, topic policies and alarm actions are not run there, while `terraform test` checks the rules, targets and alarm actions.
- **Events carry `summary` and `problemKey`.** `problemKey` is `<pipeline>#<date>#<detail-type>`; `summary` is the level in capitals, the pipeline, the type, the date and `key=<problemKey>`, for example `CRITICAL orders-daily RETRY_EXHAUSTED 2026-11-30 key=orders-daily#2026-11-30#RETRY_EXHAUSTED`. An event with no pipeline is named `interlock` (`CRITICAL interlock WATCHDOG_DEGRADED`), and it or one with no date has no key. A `CONFIG_INVALID` for a row whose ID is not a valid pipeline ID has an empty `pipelineId`, with the raw key in the message only, so it never reaches the summary.
- **Every event carries the pipeline's criticality.** The stream-router, orchestrator, sla-monitor and watchdog set `criticality` (`detail.criticality` in an EventBridge rule) on each event they publish, from the pipeline's level in the mapping row. A level change reaches events within 5 minutes: each warm orchestrator, watchdog, sla-monitor and stream-router instance keeps its own cached copy, and only the stream-router instance that receives the row's stream record reloads at once. A pipeline just raised to `critical` can therefore still publish at its old level for up to 5 minutes. A pipeline with no level, an event with no pipeline, no mapping row, or a row that cannot be read or decoded gives `critical`, so a gap pages; a failed read logs a warning and the event is still published. The event-sink writes it to the events table as the string attribute `criticality`, and the Slack header ends with the level: `*JOB_FAILED* | orders-daily | 2026-11-30 | critical`. `INFRA_ALARM` comes from CloudWatch and has none. The LocalStack e2e run checks the level on events from all four publishers; the Slack text is not posted there.
- **A Terraform module for team-owned pipeline configs, and `team: true` in the mapping file.** `deploy/terraform/modules/pipeline` takes `pipeline_file` and `control_table_name`, writes that pipeline's `CONFIG` row to a shared deployment's control table and returns its ID as `pipeline_id`. Its plan reads the mapping row and fails with the central plan's messages on a file named for another ID, a pipeline with no level, an unknown calendar, and an entry without `team: true` (`pipeline <id>: mapping entry is not marked team: true`); a deployment with no mapping row fails with the AWS provider's own error. The central plan and the module share these checks through `modules/pipeline-checks`. A `pipelines` entry with `team: true` needs no file in `pipelines_path` and counts as a level in use for the watchdog check, and `team` is written to the row as is. The central plan refuses a `team` that is not a boolean (`mapping pipelines.<id>.team "<value>" must be true or false`) and a marked entry that also has a file (`mapping pipelines.<id>: marked team: true but has a file in pipelines_path`). The Terraform role of a team needs `dynamodb:GetItem` on the `INTERLOCK#MAPPING` key. The LocalStack e2e run never runs Terraform; `terraform test` covers the module and the checks.
- **The mapping file is deployed by Terraform and checked at plan time.** `mapping_file` names one YAML file with `calendars` (the shared skip calendars), `pipelines` (each pipeline's criticality: `critical`, `high`, `low` or `non-critical`) and optional `levels` (a reminder per level as `<n>m`, `<n>h` or `none`, default 10m, 30m, 2h and none). The module writes it as the mapping row, with every level and its reminder filled in. `terraform plan` fails, listing every problem at once, on an invalid or unpadded date, a reversed or incomplete range, an unknown level or reminder format, a pipeline without a level, a level for an ID with no pipeline file, a pipeline naming a calendar the file lacks, and a `rate()` `watchdog_schedule` slower than the shortest reminder of a level in use. The Lambdas do not check the row, so one written by hand skips these checks. The LocalStack e2e run deploys neither pipelines nor the mapping file and never runs Terraform; `terraform test` covers the checks.
- **Shared skip calendars.** `schedule.exclude.calendars` names calendars kept in one control-table row (`PK=INTERLOCK#MAPPING`, `SK=MAPPING`, a JSON `mapping` attribute), each a list of dates and inclusive `{from, to}` ranges, so one shutdown or holiday list serves many pipelines. Their dates are excluded like `exclude.dates`. A config naming a calendar the row lacks, or any calendar while the row does not decode, is rejected as `CONFIG_INVALID` instead of running on the dates it meant to skip. When the mapping row is written or deleted, the stream-router instance that receives its stream record reloads at once, while other stream-router instances, the orchestrator and the watchdog reload within 5 minutes. The SLA warning and breach of an excluded run date are dropped too, while a mapping row that cannot be read still lets them through. `exclude.holidays`, which was never read, is replaced by `exclude.calendars`.
- **The watchdog has a heartbeat alarm.** `{env}-interlock-watchdog-heartbeat` fires when the watchdog Lambda has not been invoked for about `watchdog_heartbeat_minutes` (default 15, a multiple of 5 from 10 to 1440), and up to about 10 minutes more because of how CloudWatch evaluates missing data. Its `ALARM` reaches Slack and the `critical` topics through the `{env}-interlock-component-watchdog` composite alarm. Before, a disabled or stalled watchdog schedule raised nothing: the Errors alarm stays `OK` when the function never runs, so missed-schedule, SLA, cutoff, stale-run and post-run checks could stop unnoticed. With a `rate()` `watchdog_schedule` the plan fails unless the heartbeat is at least twice the interval; a `cron()` schedule is not checked.
- **Trigger auth tokens from Secrets Manager.** The Terraform module's `trigger_secrets_arn` names a secret holding a JSON object of `INTERLOCK_` variables; the orchestrator reads it at cold start (env `TRIGGER_SECRETS_ARN`) and sets each pair in its environment, and a secret it cannot use stops the cold start. Its role gets `secretsmanager:GetSecretValue` on that secret only. `orchestrator_env` sets plain `INTERLOCK_` variables for non-secret values; the secret wins on a shared name.
- **`job.maxAutoRerunAge` limits automatic reruns by age.** A `late-data` or `data-drift` rerun is requested only before `completedAt` plus this Go duration (default `120h`, at most `720h`). It may be shorter than `postRun.watchWindow`: the watch goes on for the whole window, so late data past the age still publishes `LATE_DATA_ARRIVAL`, but the stream-router writes no request, leaving a pending manual request in place; late data and drift past the age publish `MANUAL_RERUN_REQUIRED` (below). Write a manual `RERUN_REQUEST` to rerun such a date. Job-failure retries and manual requests are not limited.
- **`MANUAL_RERUN_REQUIRED` asks for a manual rerun.** When late data arrives, or a post-run sensor drifts from its baseline, past `job.maxAutoRerunAge` or after the post-run watch window, or an automatic rerun request is skipped because automatic reruns ended, and the date's last run succeeded, the stream-router publishes `MANUAL_RERUN_REQUIRED` with the job's identifiers, the last run, when it finished, the late data (for drift also its numbers and baseline) or the request's time and the `RERUN_REQUEST` row to write, once per date, reason and completion; later arrivals for that completion are only logged, and if the pipeline's level has a reminder interval, reminders (`ALERT_REMINDER`) repeat the open problem. It is recorded in the events table and also goes to Slack, as a reply in the date's thread that is shown in the channel too, with the drift field and numbers for drift and without the sensor data or baseline. Late data and drift after the watch window used to be ignored; after it drift is only compared with the date's baseline, which is never seeded or rewritten then, and nothing is recorded once that row (31 days) or the run's job log row (30 days) has expired. Rule keys `manual-rerun-alert-late-data` and `manual-rerun-alert-data-drift` are now reserved.
- **`deletion_protection` turns table deletion protection off.** The Terraform module's four DynamoDB tables keep deletion protection on by default; set `deletion_protection = false` and apply before `terraform destroy`, which then deletes the tables and their data. Tearing down used to take an `aws dynamodb update-table` call per table.
- **The `airflow` trigger supports Airflow 3.** `apiVersion: 3` starts and polls DAG runs on the `/api/v2` REST API, sending `"logical_date": null` with the `conf`. Unset or `2` keeps the `/api/v1` calls. Validation rejects any other value. Runs started before this change keep polling `/api/v1`.

### Changed (BREAKING)

- **`kms_key_arn` is replaced by `kms_key = { arn = ... }`, and a key created in the same apply plans.** With `kms_key_arn = aws_kms_key.main.arn` the plan failed with `Invalid for_each argument` on the KMS role policies, because the ARN is unknown until the key exists, and the key had to be applied first with `-target`. Whether `kms_key` is set is known at plan even when its ARN is not. Null keeps AWS managed encryption. `kms_key.arn` must still be a key ARN, or validation fails, at plan, or at apply when the ARN is only known then.
- **Configs are read from a `live` index, and every `CONFIG` row needs `live = CONFIG`.** The control table gets a sparse global secondary index `live` (hash key `live`, all attributes projected), and the config cache of the stream-router, orchestrator and watchdog loads configs with one Query of `live = CONFIG` in place of a Scan of the whole table, so the read no longer grows with the table's history. The Terraform config loader and `modules/pipeline` write the attribute; the config cache does not load a row written by hand without it, so its pipeline is not triggered or watched (an execution already running finishes), and on each such write the stream-router logs a warning and publishes `CONFIG_INVALID` naming its pipeline. Each write to a `CONFIG` row also writes the index.
- **`calendars_path` is replaced by `mapping_file`, and every pipeline needs a criticality level to deploy.** `calendars_path`, which was never read, is gone. A deployment with pipeline files fails the plan (`pipeline <id> has no criticality level; add it to the mapping file`) until `mapping_file` is set to a mapping file that gives each of them a level under `pipelines`, for example `pipelines: { orders-daily: { criticality: high } }`.
- **Calendar exclusions apply to the run date, not to the day the work happens.** A trigger sensor and the watchdog's sensor-trigger reconciliation used to skip on an excluded wall-clock day, so a T+1 pipeline ran the excluded date (its sensor arrives the next day) and held back the date before it. Now a sensor naming an excluded run date publishes `PIPELINE_EXCLUDED` for that date (in dry run too, and never as late data) and starts nothing, while a sensor written on an excluded day for a date that is not excluded starts its run. Missed inclusion dates, the relative SLA and the SLA warning and breach (a schedule made before its date joined the calendar included) skip an excluded run date with no event. To skip the run that lands on a holiday under T+1, list the date before it.
- **`job.maxDriftReruns` defaults to 2, and a spent drift budget asks for a manual rerun.** Unset, a date now gets two automatic `data-drift` or `late-data` reruns instead of one. Once they are used, drift or late data inside the watch window, and an automatic request handled over the budget, publish `MANUAL_RERUN_REQUIRED` (`blockedBy: job.maxDriftReruns`, with `rerunCount`, `budget` and for drift its numbers) once per completion and reason, instead of `RERUN_REJECTED` on every drift. Drift with the budget spent publishes no `POST_RUN_DRIFT`. `RERUN_REJECTED` with `drift rerun limit exceeded` now comes only for a date that is not `COMPLETED` or whose last run did not succeed, so an alert rule that matched it for drift should match `MANUAL_RERUN_REQUIRED`. Set `maxDriftReruns: 1` to keep one automatic rerun.
- **A `postRun.watchWindow` over `120h` no longer reruns automatically after `120h`.** Late data past `job.maxAutoRerunAge` (default `120h`) is published as `LATE_DATA_ARRIVAL` but writes no rerun request, and late data and drift past it ask for a manual rerun with `MANUAL_RERUN_REQUIRED`. Set `maxAutoRerunAge` up to the window to keep the old behaviour.
- **Drift past `job.maxAutoRerunAge` no longer publishes `POST_RUN_DRIFT`.** With no rerun the baseline stays as it is, so every later post-run write repeated it. It publishes `MANUAL_RERUN_REQUIRED` (reason `data-drift`) once per completion; an excluded date or a failed run gets none. Anything that watched `POST_RUN_DRIFT` for such dates should watch `MANUAL_RERUN_REQUIRED`.
- **A `lambda` job with no `payload` now receives a JSON event** (the run object below) instead of an empty one, and an `airflow` job with no `body` a DAG run `conf`.
- **Step function input and EMR step arguments gain the date keys**, replacing a configured key of the same name. EMR step arguments are now sent in key order.
- **`${INTERLOCK_PIPELINE_ID}`, `${INTERLOCK_SCHEDULE_ID}`, `${INTERLOCK_DATE}` and `${INTERLOCK_RUN_ID}` in a `lambda` payload or `airflow` body** expand to the run's values, JSON-escaped, instead of environment variables of those names.
- **The `databricks` trigger starts the configured job with `run-now`, and `jobId` is that job's numeric ID**, quoted as a string so an ID above 2^53 stays exact. It called `runs/submit` with `jobId` as the run name, which needs a task definition and could not start an existing job, and the documented `body` field was never read. `arguments` now go out as `job_parameters` instead of `notebook_params`, with `par_day` and, for hourly dates, `par_hour` added, so the job must define those job-level parameters. Validation rejects a `jobId` that is missing, unquoted or not a positive base-10 integer, and the trigger checks it again before any request.
- **The `SFN_TIMEOUT` detail key `ttlExpired` is now `staleAt`** (RFC3339 UTC), the trigger row's stale deadline, and its `actionHint` reads "step function passed its stale deadline: check SFN execution history".
- **`sla.deadline` needs `expectedDuration`, and its format is checked.** A config with a deadline and no `expectedDuration`, or one that is not a Go duration, used to load and then got no `SLA_WARNING`, `SLA_BREACH` or `SLA_MET` at all. It is now rejected as `CONFIG_INVALID`, as are a zero or negative `expectedDuration`, a deadline that is not `HH:MM` or `:MM` (a one-digit hour such as `9:00` used to be accepted), and an `sla` block with neither `deadline` nor `maxDuration`.
- **Every pipeline must set `schedule.trigger` with a `cutoff`,** its latest automatic start. A config without one is rejected as `CONFIG_INVALID`. Past the cutoff the date is closed with `SENSOR_DEADLINE_EXPIRED` and only a `RERUN_REQUEST` runs it, so no date starts on its own at an arbitrary age. For a first run, an evaluation window that runs out now releases the date until the cutoff, and `VALIDATION_EXHAUSTED` is published only for a rerun.
- **The cutoff applies to every run key.** A date-only sensor on a pipeline with an hourly `:MM` cutoff, or an hourly sensor under a daily `HH:MM` cutoff, used to have no cutoff: it could start at any age and, when its evaluation window ran out, ended with `VALIDATION_EXHAUSTED`. A daily cutoff now covers the hourly keys of its date, and an hourly `:MM` cutoff falls MM minutes after a daily key's day ends. For hourly data under a daily cutoff, set `cutoffDayOffset` to 1 or more; with 0 and a `14:00` cutoff, hours `T13` to `T23` are closed with `SENSOR_DEADLINE_EXPIRED`.
- **With `sla.deadline`, the cutoff may not be earlier than the SLA breach time.** A pipeline keeps starting on its own until its SLA is missed; after the cutoff it only alerts and waits for a `RERUN_REQUEST`. The two times are compared in their own time zones on four dates across the year, so a cutoff that falls behind the deadline in some season is rejected. The check covers the run keys the deadline applies to: the daily key for a daily `HH:MM` deadline, the hourly keys `T00` and `T23` for an hourly `:MM` one. With the cutoff and the deadline in one zone, an hourly deadline under a daily cutoff needs `cutoffDayOffset` 1 or more. A pipeline with only `maxDuration` needs a cutoff but has no such check, since its breach time depends on when the data arrives.
- **`schedule.evaluation.window` and `interval` are checked.** A value that was not a Go duration used to fall back to the default without a word, and an interval under one second made the state machine evaluate in a tight loop. Both must now be whole seconds of at least `1s`, the interval may not exceed the window, and the window may allow at most 1000 evaluations (the Step Functions history limit).
- **`schedule.evaluation.window` plus the job poll window must fit the execution timeout.** With a 6h window and the default 4h `sfn_timeout_seconds` the execution used to time out mid-evaluation, with no `EVALUATION_RELEASED`, and the date was closed with `SFN_TIMEOUT`. Such a config is now rejected as `CONFIG_INVALID`. Raise `sfn_timeout_seconds`, or shorten the window or `jobPollWindowSeconds`. The longest retry wait counts toward the timeout too (below). The LocalStack deploy uses a 4h timeout.
- **`enable_emr_serverless_trigger` needs `emr_serverless_execution_role_arns`**, the IAM role ARNs job runs execute under, or the plan fails, and an `emr-serverless` job needs `executionRoleArn` and `entryPoint` (see Fixed).
- **Trigger conditions and rules are checked when the config loads.** An unknown operator (`eq`), a threshold that is not a number, an `age_lt` value that is not a Go duration (`1d`), `equals` without a value, a missing key or field, and `validation.trigger: ANY` with no rules used to load; the pipeline then never started, or no date ever passed validation. Each is now `CONFIG_INVALID`. Two forms that did run are rejected as well: a key containing `#` or equal to one of Interlock's own row names, which matches one fixed period or Interlock's own rows, and a `validation.trigger` other than `ALL` or `ANY`, which ran as `ALL` (so did a typo such as `ANYY`).
- **`schedule.time` must be `HH:MM`.** A value that did not parse was ignored, so `IRREGULAR_SCHEDULE_MISSED` fired at local midnight instead of at that time. It is now rejected, as is `schedule.time` without `schedule.include`. A one-digit hour such as `9:00`, which did work, is rejected too.
- **An airflow `url` or databricks `workspaceUrl` with a query, a fragment or user info is rejected.** Such a base swallowed the API path, so requests carrying the token went to the wrong path on that host. User info does not change the path, but it was stored in the clear with the run in the Step Functions execution history; send credentials in `headers`. A value that is not an `https` URL with a host is rejected too.
- **Airflow and Databricks base URLs must use `https`, and an `http` trigger `url` may not hold user info.** A plain `http://` base sent the bearer token in clear text; user info in an `http` trigger url reached the job log and the Step Functions history when a request failed. A failed `http` trigger request now reports its URL without the query, fragment or user info. An `http` trigger `url` that is not an `http` or `https` URL with a host is rejected too.
- **SLA alerts follow the trigger row.** While a date's row is `RUNNING`, `SLA_WARNING`, `SLA_BREACH`, `RELATIVE_SLA_WARNING` and `RELATIVE_SLA_BREACH` go out at their times whatever the job log says, unless the date already has an SLA verdict (see Fixed). A job that has reported success can still get them until its run is `COMPLETED`, normally within one job check interval (60s by default). If the final status cannot be recorded, or the step that ends a date after a failed launch fails after writing its job row, the row stays `RUNNING` and alerts due meanwhile go out until the watchdog closes the stale row (by default 4.5h after the latest attempt started). Where the cancel step ran, the watchdog has to schedule `SLA_WARNING` and `SLA_BREACH` again, so one due before its next pass is not sent.
- **A retry after a job failure waits before it starts the job again.** Retries used to start at once, so a fault lasting ten minutes could use up `maxRetries` within minutes. Retry N now waits 60 seconds doubled per retry, at most 15 minutes (1, 2, 4, 8, 15, ... minutes), for permanent failures too. The date stays `RUNNING` meanwhile. The longest wait a pipeline's budgets allow now counts toward the execution timeout: `schedule.evaluation.window` plus the job poll window plus that wait must fit `sfn_timeout_seconds`, or the config is rejected as `CONFIG_INVALID`. The check runs each time a stored config is loaded, so one whose two windows come within that wait of the timeout (60 seconds at the defaults, 15 minutes from 5 retries up) is rejected at the next load unless both `maxRetries` and `maxCodeRetries` (default 1) are 0. Apply the whole deploy before runs start: a run started by the previous stream-router or watchdog on the new state machine fails at its first state, and its date stays `RUNNING`, with no `SFN_TIMEOUT`, until DynamoDB deletes the row at the `ttl` the previous version gave it.
- **The watchdog creates a run date's SLA schedules when its warning time is at most 6 hours away**, instead of as soon as the run date is within two days (UTC). It used to issue two `CreateSchedule` calls per pass for every pending run date in that window, up to 146 for an hourly pipeline in UTC with its rows written ahead, which could use up its 60 second timeout. If no pass schedules a date in the 6 hours before its warning (a watchdog outage, a rejected config, throttling, a `watchdog_schedule` slower than 6 hours), its `SLA_WARNING` is not sent, nor its `SLA_BREACH` if that lasts until the breach. A change to `sla.deadline`, `expectedDuration`, `timezone` or `deadlineDayOffset` now reaches every date not yet scheduled; a date already scheduled keeps its old times, so delete its two schedules to move them, at least 5 minutes after the change.
- **Event rows in the events table have the sort key `{tsMillis}#{eventType}#{hash}`** instead of `{tsMillis}#{eventType}`. `hash` is 16 hex characters taken from the event's content (see Fixed). Queries on a range of milliseconds work as before. Anything that reads a row by its exact key or splits the key must change. Rows written before the upgrade keep the old key until their TTL removes them.
- **The stream-router no longer writes `late-data-arrival` and `rerun-rejected` rows to the joblog table.** One of each went in for every late trigger-sensor write once the rerun budget was spent, and every lookup of a date's run outcome paged past them: with a long watch window and a sensor rewritten every 20 minutes, thousands of rows. The events table records the same things as `LATE_DATA_ARRIVAL` and `RERUN_REJECTED`, and `RERUN_REJECTED` now carries the request's `reason` and the rejection's `why` in its detail, so nothing the rows held is lost. A rerun refused because the date is excluded publishes `PIPELINE_EXCLUDED` with the same two keys. Rows of these kinds already stored are still skipped when a run's outcome is read, until their 30-day TTL removes them. Anything that read them from the joblog table should read the events table instead.

### Changed

- **The sla-monitor role gets `dynamodb:UpdateItem` on the control table**, to record the SLA verdict on trigger rows. A date judged before the upgrade has no `slaVerdict`, so its next rerun is judged once more.
- **The LocalStack e2e deploy delivers alerts to a mock Slack.** `deploy.py deploy --e2e` turns on the alert-dispatcher's queue mapping with a dummy token, and an e2e build posts to the mock's `chat.postMessage`; a production build always posts to Slack. The harness reads alerts from a capture queue. The e2e run checks one post per alert and the threads for a run date and for dateless alerts.
- **The LocalStack deploy moves an alert Slack refused 10 times to a DLQ.** `deploy.py deploy` creates `local-interlock-alert-dlq` (14 days) and gives `local-interlock-alerts` its redrive after 10 receives, as Terraform does; `teardown` deletes it. Under `--e2e` the dispatcher waits at most 2 seconds between tries. The LocalStack e2e run checks a rate-limited post retried after its `Retry-After`, and an alert refused every time landing in the DLQ after 10 tries with no post and no thread.
- **The LocalStack deploy sends events the event-sink failed on to a DLQ.** `deploy.py deploy` creates `local-interlock-event-sink-dlq` and sets it as the event-sink's failure destination, as Terraform does; `teardown` deletes it. The LocalStack e2e run checks that an event the sink cannot decode lands there after three tries and is not written to the events table.
- **Sensor-trigger reconciliation reads only the trigger key's rows and dates up to 8 days past their cutoff.** Each pass read every `SENSOR#` row of every pipeline and ran one trigger Query per ready row, so both grew with the history Interlock never deletes. It reads the rows whose keys begin with the trigger key with one consistent Query, and the trigger rows over the dates it acts on with one consistent Query per pipeline; a failed Query is logged and skips the pipeline until the next pass. A date is acted on until 8 days after its cutoff, however old the date itself is, so a ready sensor row with no trigger row for an older date is never closed by the watchdog; the stream-router closes it when the row is written again. On the watchdog read count fixture a pass makes 32 read calls instead of 810 and reads 1,473 items instead of 2,107, and reconciliation uses about 40 read capacity units a pass instead of about 420, most of the old cost being the 781 trigger lookups, each billed at least half a unit. One shape reads more: a pipeline with a single sensor row overwritten each period reads about half a unit more per pass, since its one consistent trigger Query costs a full unit where the lookup cost half. The trigger key's own rows are still all read: give per-period sensor rows a `ttl` (see Pushing Sensor Data). The LocalStack e2e run checks a date with `cutoffDayOffset` 7 closed by reconciliation 9 days after it; the read counts are checked in unit tests only.
- **The watchdog finds open problems on the `live` index and runs no Scan.** A `PROBLEM#` row carries `live = PROBLEM` from the write that opens it until it is deleted. The open problems check reads those rows with one Query of `live = PROBLEM`, filtered to `PROBLEM#` sort keys, in place of a Scan of the whole control table, and reads the hand-written `STOP_REMINDERS#` rows with one consistent Query per pipeline that has an open problem. A `PROBLEM#` row written by hand without `live` is not seen by the check. The watchdog role loses `dynamodb:Scan`. In the watchdog read count a pass reads 2,107 items instead of 4,487.
- **The start-by and cutoff checks read a pipeline's trigger rows with one consistent Query per check.** Each run date's trigger row used to take its own consistent GetItem: on the watchdog read count fixture, about 218 reads of one unit each, where one Query per check and pipeline reads about 9 units for the hourly pipeline. A pipeline with hourly trigger rows and few run dates past due can read up to about 10 units where it read 1. Before it sends `SCHEDULE_MISSED`, the start-by check reads the date's trigger row again by key, so a run that started after the Query is not reported.
- **The watchdog finds running triggers on the `live` index.** A trigger row carries `live = RUNNING` while its status is `RUNNING`; every write that sets another status removes it. The stale trigger check reads those rows with one Query of `live = RUNNING` in place of a Scan of the whole control table, so the read grows with the runs in progress rather than with the trigger rows, which are never deleted. A `RUNNING` row written by hand without `live` is not seen by the check.
- **A `RERUN_REQUEST` for a date with no trigger row is rejected.** The stream-router publishes `RERUN_REJECTED` (`no run to rerun for <date>`) instead of `INFRA_FAILURE` ("lock reset failed"), since nothing failed: the date never ran, or an evaluation released it before its cutoff. No budget is spent, and the rejection goes to Slack only, not the SNS topics. `INFRA_FAILURE` is left to dates that end `FAILED_FINAL`.
- **The watchdog's inclusion check looks back 8 days.** It checks the 3 most recent inclusion dates up to 8 days before the current date in `schedule.timezone` (that date included), as many days as it looks back for `RUN#` rows. It used to take the 3 most recent past dates however old, so a monthly or quarterly date missed long ago stayed in the check. A missed date older than 8 days is no longer reported.

### Removed

- **`sns_alarm_topic_arn` is gone.** Alarms notify the `critical` topics of `alert_sns_topic_arns` instead, and only on `ALARM`: the `OK` notification is dropped. A module call that still sets `sns_alarm_topic_arn` fails the plan; move the ARN to `alert_sns_topic_arns = { critical = [<arn>] }`.
- **`sla.critical` is gone.** It was copied into the state machine input and the sla-monitor input, and nothing read it. A config that still sets it loads, and the key is ignored; give the pipeline a level in the mapping file instead.
- **The sla-monitor Lambda no longer accepts the `schedule`, `reconcile` and `calculate` modes**, and rejects them as unknown. Nothing in the deployment sent them: the watchdog creates the SLA schedules and Scheduler invokes `fire-alert`.
- **The worker pool, stage decorators, Lambda context middleware, health-check, profiler and stream batch handler packages added in 0.10.0 are gone.** They were never wired into a Lambda.
- **The dead-letter queue and audit tracker packages added in 0.10.0 are gone.** Nothing imported them once the stream batch handler went, and `github.com/oklog/ulid/v2` left the dependencies with them.
- **`schedule.calendar` is gone.** It was never read; list the dates in `exclude.dates`. A config that still sets it loads, and the key is ignored.
- **The README no longer lists six application metrics or a `correlation_id` log field.** Neither was ever emitted. The unused correlation-ID logger, the metric name constants and the `Tracer` and `Meter` accessors behind them are gone too.
- **The orchestrator no longer reads `STAGE_TIMEOUT`, `SHUTDOWN_BUFFER`, `WORKERS_PER_STAGE`, `DLQ_QUEUE_URL`, `DLQ_MAX_RETRIES`, `CB_TRIP_AFTER` or `CB_TIMEOUT`.** Nothing used them, and an invalid value no longer stops it at cold start.
- **BREAKING: `POST_RUN_DRIFT_INFLIGHT` and the during-run drift check are gone.** A post-run sensor written while the date's trigger is `RUNNING` is no longer compared. The baseline is captured when the run completes, and later writes are compared with it. The check needed a baseline from an earlier completion, which a first run, its retries and an accepted rerun do not have, and while it runs the job is usually rewriting that data anyway. Remove any EventBridge rule or alert routing that matches it.

### Fixed

- **A rerun of a date that already had an SLA verdict published another.** When late data, drift or a manual request reran a date whose first run had met its SLA, the rerun's cancel step published `SLA_BREACH` if it ended after the breach time (opening a problem and paging), or a second `SLA_MET` before it. The cancel step records the verdict it publishes as `slaVerdict` on the date's trigger row and publishes none for a date that has one, so a date is judged by the first run that yields a verdict. A first run that failed before the breach has no verdict, and its rerun is judged. A first run that ends after its breach schedule fired still gets both `SLA_BREACH` events. A failed verdict write is logged at error level and does not fail the step. A date with a verdict also gets no `SLA_WARNING`, `SLA_BREACH`, `RELATIVE_SLA_WARNING` or `RELATIVE_SLA_BREACH` while a rerun runs: the watchdog creates no Scheduler entries for it, skips its relative check, and an entry that fires anyway publishes nothing. Reminders of an open `SLA_BREACH` go on while the row is `RUNNING`. The LocalStack e2e run checks a late-data rerun ending after the breach and a manual rerun after it: no Scheduler entry for the date while the rerun runs, none due at 08:30, `SLA_MET` once and `slaVerdict` on the row.
- **A rerun accepted right after a run completed took the date's SLA verdict.** Late data or drift handled between the run's completion and its cancel step (usually a few seconds, longer when the step is throttled) started a rerun that set the trigger row `RUNNING`, so the first run's cancel step withheld `SLA_MET` and recorded no verdict, and the rerun was judged instead, with its own scheduled and relative SLA alerts. The state machine passes the cancel step how its own run ended, as `status` (`COMPLETED` or `FAILED_FINAL` from CompleteTrigger, `FAILED_FINAL` after the trigger runs out of attempts), through two new Pass states, `SetRunStatus` and `SetRunStatusFailedFinal`. `SLA_MET` needs `COMPLETED` there whatever the row shows, and the event's `status` detail is that outcome. A date with no trigger row or with a verdict still gets none. `CancelSLAOnCompleteTriggerFailure` passes no status and is judged by the row. A cancel step delayed past the whole rerun still leaves the verdict to the rerun. The LocalStack e2e run cannot produce this race on demand; unit tests and the state machine contract test, which checks every route into `CancelSLASchedules` sets the status, cover it.
- **The watchdog could close a run that ended during its pass.** It acted on the copy of a stale `RUNNING` row it had just read, so a run that completed, was released or was restarted by a rerun right after that read got `SFN_TIMEOUT` and was set `FAILED_FINAL`, and a released date got a new `FAILED_FINAL` row. The check now reads the row again by key before it alerts and leaves it alone unless it is still `RUNNING` and stale, and sets `FAILED_FINAL` only while the row is `RUNNING` with the `staleAt` that read saw. A run that changes between the read and the write can still get `SFN_TIMEOUT`, but its row is not touched.
- **A zero or negative `sla.maxDuration` (`0s`, `-1h`) passed validation, so the relative SLA breached at the first sensor arrival.** Validation now rejects it with `sla.maxDuration must be positive`, and reports no second `expectedDuration` error for it.
- **The dry-run SLA projection reported `met` for a relative SLA without checking it.** A pipeline with `sla.maxDuration` and no `deadline` always got `DRY_RUN_SLA_PROJECTION` and `DRY_RUN_COMPLETED` with `met`. A dry run now records the date's first sensor arrival when a trigger sensor write first passes the trigger condition before the cutoff, as the live path does, in its own `dry-run-first-sensor-arrival#<date>` row that live runs and the watchdog never read, and the projection compares the trigger time plus `expectedDuration` with that arrival plus `maxDuration`, so rules that pass hours after the first write can project `breach`. With both SLAs set it uses the earlier breach. The detail adds `deadline`, `marginSeconds` (now whole seconds), `maxDuration` and `sensorArrivalAt`. Rule key `dry-run-first-sensor-arrival` is now reserved. With no breach time, or one that could not be computed, the status is `n/a` instead of `met`.
- **`POST_RUN_SENSOR_MISSING` was checked only for the daily run date equal to the current UTC date, so T+1 runs, hourly runs and runs whose sensor timeout ended after UTC midnight never got it, while calendar-excluded dates did. It also fired although the sensor had arrived unless its `updatedAt` was epoch milliseconds, missed sensors written under a per-period key, and never fired when the sensor did not exist at completion.** The watchdog now checks every completed run date, daily or hourly, from 8 days before the current UTC date through 2 days after it, and alerts once per date on its first pass after the deadline (`completedAt` plus `sensorTimeout`), no later than 24 hours after it, so a longer watchdog outage skips the date. The event's `date` is the trigger key and its detail adds `completedAt`. Calendar-excluded dates get none. A post-run sensor has arrived once the stream-router has handled a write of it whose data names the run date, under its key or `<key>#<date>`, while the date was `COMPLETED` (the `arrived` marker); the watchdog no longer reads `updatedAt`, the sensors or the baseline. A post-run sensor for a run date other than the current UTC date must carry `date` (and `hour` for an hourly run), or that date alerts; one written only while the run was `RUNNING` records no arrival.
- **`POST_RUN_SENSOR_MISSING` fired after a drift rerun although the post-run sensor had arrived.** The rerun's completion captured the drifted value as the new baseline, so the unchanged sensor read as missing. The stream-router now records the arrival as `SENSOR#postrun-check#{date}` (`arrived`) when a post-run rule's sensor is written for a `COMPLETED` date under the rule's key or its key for that date or hour, before any rerun request, and the watchdog skips a date with that marker. Once a date has that marker, a later rerun of it gets no `POST_RUN_SENSOR_MISSING` either, even if no post-run sensor follows the rerun.
- **A post-run sensor first written after the run completed (a per-period key, or a sensor's first ever write) had no baseline, so later changes to it were never reported as `POST_RUN_DRIFT` and never requested a rerun.** Its first value after completion is now the baseline for later writes. A dry-run pipeline does the same and reports `DRY_RUN_DRIFT`.
- **`IRREGULAR_SCHEDULE_MISSED` compared inclusion dates with the UTC date, so west of UTC it fired the evening before the date and was then never sent for a real miss; east of UTC it waited for UTC midnight.** Dates are now compared in `schedule.timezone`.
- **When an alert could not be published, the watchdog still closed the stale run as `FAILED_FINAL`, or still wrote the once-per-date marker for a missed inclusion date or a missing post-run sensor, so the alert was lost for good.** The run now stays `RUNNING` and the marker is not written, and the next pass tries again.
- **A run whose execution died could be deleted by DynamoDB before the watchdog reported it: no `SFN_TIMEOUT` was sent and the watchdog then started the date a second time.** A running trigger row now carries its stale deadline as `staleAt` and no `ttl`, so DynamoDB never deletes it and a row its execution left `RUNNING` is closed only by the watchdog. A pipeline switched to dry-run has its leftover running row closed the same way.
- **A run that did not complete (it ended `FAILED_FINAL`, its final status could not be recorded, or its status could not be read) was reported as `SLA_MET` when it ended before its breach time.** `SLA_MET` is now published only for a run that ended `COMPLETED` (the status the state machine passes the cancel step, else the trigger row's), while `SLA_BREACH` is still published when the breach time has passed.
- **A run the watchdog started (a recovered trigger) had no first-arrival record, so it got no `RELATIVE_SLA_WARNING`, no `RELATIVE_SLA_BREACH` and, without a `deadline`, no SLA verdict.** The run now records the arrival when the watchdog starts it, so the SLA verdict counts `maxDuration` from that start, and `RELATIVE_SLA_WARNING` and `RELATIVE_SLA_BREACH` fire for the run dates the watchdog checks.
- **After a launch ran out of retries (`RETRY_EXHAUSTED`) the date's trigger row was deleted, so a later sensor write started it again, and the watchdog started it again 30 days later when its job rows expired.** The date now ends `FAILED_FINAL`: nothing starts it again automatically, a `RERUN_REQUEST` runs it, and it is no longer also reported as `SCHEDULE_MISSED`. A `RETRY_EXHAUSTED` that cannot be published fails the step and is retried; if it keeps failing, the row stays `RUNNING`, a `RERUN_REQUEST` is rejected as in progress, and the watchdog closes the date with `SFN_TIMEOUT` once its `staleAt` passes. A launch that runs out of retries after its breach time now also gets `SLA_BREACH` from the cancel step, as a job that fails after its breach time does, so it can follow the scheduled `SLA_BREACH`.
- **A rerun whose execution could not start deleted the date's trigger row and still spent the rerun budget, so the retried request was rejected and the date lost its record.** The date now keeps its status, no budget is spent, and a retry of the request can start the rerun.
- **A rerun request for a date whose run is still in progress started a second execution beside it.** It is now rejected with `RERUN_REJECTED` and spends no budget; request it again once the run ends. A run whose execution ended without closing its row (it timed out or was stopped, or the step that would have closed the row failed) stays `RUNNING` until the watchdog's stale-trigger check closes it with `SFN_TIMEOUT`, once its stale deadline (`staleAt`) has passed: `sfn_timeout_seconds` plus 30 minutes from the run's latest attempt (4h30m by default), plus up to one watchdog interval. Dry-run pipelines report the same rejection.
- **A sensor whose key merely began with the trigger key or a post-run rule key (`orders-count` beside `orders`) was treated as that sensor: it could start the run, was handled as late data, and its own post-run checks never ran.** A sensor now matches a key only when it is that key or that key followed by `#` and a period, such as `orders#2026-03-10`.
- **A rejected or accepted rerun, or a late-data row, no longer hides the date's last run from the circuit breaker and the late-data check.** Asking twice no longer gets a rerun past the breaker, and late data after a rejected rerun is reported again. Late-data and drift reruns are not sent through the breaker.
- **The rerun circuit breaker rejected every rerun of a successful date when its sensors' `updatedAt` values were RFC3339**, the documented format. It and `age_lt` now read RFC3339, epoch seconds and epoch milliseconds (a number or a string of digits), and the breaker treats an `updatedAt` it cannot read as absent, with a warning in the stream-router log.
- **With `kms_key` set, the orchestrator, watchdog, sla-monitor and event-sink roles had no grant on the key**, so they could not read or write the encrypted tables. Only the stream-router and alert-dispatcher roles were granted it, for their queues. Every Lambda role now gets `kms:Decrypt` and `kms:GenerateDataKey` on the key, and `kms_key.arn` must be a key ARN: an alias ARN, key ID or wildcard fails validation, at plan, or at apply when the ARN is only known then.
- **Every job learns the date it runs for, so a rerun or retry processes its own date.** A `step-function` job gets `par_day` (`YYYYMMDD`) and, for an hourly date, `par_hour` (`HH`) as top-level keys of its execution input, and an `emr` step gets `--par_day=YYYYMMDD` and `--par_hour=HH`, like `glue`. A `lambda` payload and an `airflow` body expand the run identity variables; with none configured, the function's event or the DAG run's `conf` is the object the `http` default body is (`par_day`, `par_hour` for hourly dates, `pipelineId`, `scheduleId`, `date`, `runId`). An `emr-serverless` job gets `--par_day` and `--par_hour` as entry point arguments.
- **The `emr-serverless` trigger can start a job run.** It called `StartJobRun` with only the application ID and job name, so EMR Serverless rejected every start for want of an execution role and a job driver. A job now names its runtime role in `executionRoleArn` and its `entryPoint`, which runs as a `spark-submit` with the optional `entryPointArguments` and `sparkSubmitParameters`; a config missing either fails before the call. The client token is the SHA-256 of the run ID, so a start the Trigger state retries reuses the token and EMR Serverless does not start a second job run, while a failure retry or rerun, with its own run ID, starts a new one. The Terraform module's new `emr_serverless_execution_role_arns` lists the runtime roles, and the orchestrator gets `iam:PassRole` on them, only when passed to `emr-serverless.amazonaws.com`.
- **Alerts never reached Slack on a default deploy.** The alert queues were encrypted with the AWS managed SQS key, which EventBridge cannot use, so it could not deliver alert events to them. They now use SQS-managed encryption (SSE-SQS) unless `kms_key` is set; a customer key needs the EventBridge key policy statement shown in the Terraform deployment docs.
- **Every `step-function` run ended as a timeout.** The orchestrator was granted `states:DescribeExecution` on the state machine ARNs, but AWS authorizes it on the execution ARN, so every status poll was denied. It is now granted on `execution:<name>:*` for each state machine (an alias or version suffix is dropped), and `sfn_trigger_arns` rejects anything but a state machine, alias or version ARN. `emr-serverless:GetJobRun` had the same mistake, granted on the application rather than its job runs, and is now granted on `<application>/jobruns/*`.
- **The `step-function` docs showed an `input` field that was never read.** The config field is `arguments`, a map whose entries become top-level keys of the execution input; the docs now say so. Nothing was removed.
- **An invalid `airflow` body no longer quotes part of an expanded variable in the error.** The body is parsed after `${...}` expansion, and the JSON decoder's message could quote a character of an `INTERLOCK_` value such as a token; the error is now fixed text.
- **Trigger errors no longer carry the tokens their request was sent with.** An endpoint that echoes the request in its error response, or a `lambda` function that puts its event in its error, could put an `INTERLOCK_` value into the job log, events and Slack. Every `INTERLOCK_` value of 4 or more characters that `${...}` put into the request is now replaced with `[REDACTED]` in that request's error and in status poll errors, as is, JSON-escaped or URL-encoded, before the error body is cut to its limit. `airflow` and `databricks` error bodies are now truncated to 512 bytes and stripped of control characters like `http` ones, as is a `lambda` function error. A `lambda` payload that is not valid JSON after expansion fails before the invoke with fixed text.
- **Trigger calls no longer follow a redirect that sends the configured headers elsewhere or drops the request.** A redirect is followed only to the same host as written in the URL, including any explicit port, keeping the scheme or going from `http` to `https` (so an upgrade is followed when the URL has no port), and keeping the method. One to another host or port, from `https` to `http`, or one that changes the method (a 301 or 302 turns a POST into a GET without its body) is refused, and the call fails with an error naming the redirect target. An `http` job whose POST (or other non-GET request) is answered with 303 See Other counts as triggered; the redirect is not followed. A GET follows a same-origin 303 like any other redirect. `http`, `airflow` and `databricks` responses are read up to 1 MiB; a larger one fails with `response exceeds 1 MiB`.
- **`airflow` and `databricks` status polls now send the trigger's headers.** They went out with none, so an API that needs a token answered every poll with 401 and the run only ended at the state machine timeout. The headers are expanded and redacted like the trigger's own, and a poll runs only when the run's URL has the scheme and host of the trigger config, so a token is never sent elsewhere. Changing a trigger's URL while a run is polling therefore stops the polls for that run until the state machine times out.
- **A `databricks` status poll's message is cleaned before it reaches the job log.** It now ends with the run's `state_message` after the life cycle and result states, and is stripped of control characters, has `INTERLOCK_` header values redacted and is cut to 512 bytes, like an error body. A `databricks` response that is not a JSON object, or whose `run_id` is not a positive integer, fails with fixed text instead of the JSON decoder's message, which could quote up to 1 MiB of the response.
- **A `lambda` job that outlasts the orchestrator is no longer invoked again.** The orchestrator Lambda timed out waiting on the call, so the Trigger state retried and invoked the function a second time, and CompleteTrigger could then start a retry that invoked it a third. The call now waits until 15 seconds before the orchestrator's deadline (about 100 seconds) and then records one `fail` row with the new category `OUTCOME_UNKNOWN`, which CompleteTrigger never retries: the run ends `FAILED_FINAL`, and the row's `JOB_FAILED` alert carries the message. The function keeps running to its own timeout and its result is not recorded. Longer jobs belong in a `step-function` trigger. CompleteTrigger also no longer takes a failed read of the run's row as a transient failure; the error goes to the task's own retry, so no attempt starts on a guess.
- **An incomplete or misspelt trigger config is now rejected when the config loads**, instead of failing each time the job triggers. Validation decodes `job.config` as the orchestrator does and reports a key the job type does not have (such as `dag_id` for `dagId`) and each empty field the trigger requires: `url` (http), `url` and `dagId` (airflow), `jobName` (glue), `clusterId`, `stepName` and `command` (emr), `applicationId`, `jobName`, `executionRoleArn` and `entryPoint` (emr-serverless), `workspaceUrl` and `jobId` (databricks), `stateMachineArn` (step-function) and `functionName` (lambda). An `http` `method` must be empty or one of `GET`, `HEAD`, `POST`, `PUT`, `PATCH` and `DELETE` in upper case, since a lower-case `get` escaped the redirect rule for `GET`. The orchestrator validates the config it reads at trigger time too, so a row rewritten after a run started fails the Trigger step, naming the reasons, before anything is sent. An `emr-serverless` `--par_day` or `--par_hour` entry point argument with no value after it is rejected, as the run date would overwrite the next flag or be appended as a second copy. The emr docs example gains the `stepName` and `command` it needed, the airflow docs drop a `pollInterval` key that was never read, and the docs now use the decoded key names (`dagId`, `clusterId`, `stateMachineArn`).
- **The `glue` false-success check reads the job insights stream from the group Glue writes it to.** After a run reports `SUCCEEDED`, the orchestrator looks for a `GlueExceptionAnalysisJobFailed` event in the run's job insights stream. It read the group `GetJobRun` reports, `/aws-glue/jobs`, which holds no streams, so it never saw that event; it now always reads `/aws-glue/jobs/logs-v2`. A job with a security configuration or a custom `--continuous-log-logGroup` writes elsewhere and gets no check. Glue 5.0 writes no job insights stream, so its runs get no false-success check either. The failure reason has control characters other than newline and tab removed and is cut to 512 bytes. The driver log `ERROR`/`FATAL` check is removed: it read a `<runId>` stream that Glue does not write, and Glue's driver logs carry an `ERROR` line on most successful runs. A failed CloudWatch Logs query, other than a missing stream or log group, now logs a warning naming the log group, the stream and the AWS error code. A CloudWatch Logs client that cannot be built now logs a warning naming the log group, the run and the error code. Neither fails the run. The orchestrator's `logs:FilterLogEvents` grant no longer includes `/aws-glue/jobs/error`.
- **A `databricks` start that the Trigger state retries no longer starts a second run.** `run-now` went out without an `idempotency_token`, so when the response was lost and the step retried, Databricks started the job again. The token is now the SHA-256 of the run ID in hex (64 characters, the API's limit), so a Trigger state retry, or a redrive of the same execution that runs the Trigger state again, gets the run it already started, while a failure retry, rerun or watchdog start, with its own run ID, starts a new one.
- **The run identity variables can no longer be set as trigger values.** A trigger secret key or an `orchestrator_env` key named `INTERLOCK_PIPELINE_ID`, `INTERLOCK_SCHEDULE_ID`, `INTERLOCK_DATE` or `INTERLOCK_RUN_ID` was accepted and then silently lost to the run's own value; the secret now stops the cold start and the plan fails.
- **Trigger request URLs escape the IDs they carry.** The `airflow` trigger pasted the configured DAG ID and the DAG run ID Airflow returned into its request paths as they were, and the `databricks` status poll did the same with the run ID in its `run_id` query, so a `/`, `?`, `#` or `..` in one could change the path or query sent to the configured host. Each ID now goes out as one escaped path segment or one query value, and the `airflow` trigger refuses a DAG ID or DAG run ID of `.` or `..`, which would still be a dot segment after escaping.
- **A pipeline with only `maxDuration` and `RUN#` rows logged `SLA calculate failed` at ERROR on every watchdog pass.** The watchdog's proactive SLA scheduling now skips a config with no `deadline`, since a relative SLA has no absolute schedule.
- **A rerun of a date that had ended in a launch or validation failure could get no `SLA_WARNING`, `SLA_BREACH` or relative SLA alerts:** whether a run was finished was read from the newest job row, and the rerun was only seen as running when its `rerun-accepted` row had been written. A date's trigger row now decides, and the job log only when there is no trigger row. A restart of a released date is reported as `JOB_TRIGGERED` even when a rejected rerun request was recorded after the release. A rejected rerun request recorded above a finished job's result, on a date with no trigger row, no longer lets the watchdog start the date again, or lets the date be closed with `SENSOR_DEADLINE_EXPIRED` or get SLA alerts.
- **A throttled Lambda call is retried for three minutes before the execution fails.** Outside the Trigger state, a throttled orchestrator or sla-monitor call was retried for 14 seconds and then failed the execution; on Trigger it used up launch attempts (210 seconds at the default). Every state now retries throttling seven times, after 2, 4, 8, 16, 32, 60 and 60 seconds, separately from its other retries.
- **An execution that failed in Evaluate, CheckJob or ValidationExhausted (a crash, or throttling that outlasted its retries) published no event for the date and left the date `RUNNING` until the watchdog's `SFN_TIMEOUT` 4.5 hours later.** It now publishes `INFRA_FAILURE`, whose message carries the error and its cause, and ends the date `FAILED_FINAL`, so a `RERUN_REQUEST` can run it at once. If the job had been launched it may still be running: check it before requesting the rerun.
- **A run whose date was of the other cadence than `sla.deadline` got an `SLA_MET` or `SLA_BREACH` against a time that was not its deadline:** for a daily date under an hourly `:MM` deadline, minute MM of the hour the cancel step ran in, on that date; for an hourly date under a daily `HH:MM` deadline, HH:MM on its date. Such a date gets no SLA schedules, and now no verdict either (a relative SLA still gives one). Its dry-run projection has no `deadline` or `marginSeconds` and the status `n/a`.
- **`RELATIVE_SLA_WARNING` and `RELATIVE_SLA_BREACH` were only checked for daily run dates of today and yesterday (UTC), so hourly run dates and runs started two or more days after their date got none.** The watchdog now checks every run date from 8 days back to 2 days ahead (UTC) that has a first sensor arrival. It sends nothing once a date's breach time is more than 24 hours past, so a breach it could not send within 24 hours is lost. A rerun started later than that gets no `RELATIVE_SLA_BREACH`; a rerun of today's or yesterday's daily date used to get one if none had been sent.
- **A long launch error filled the Slack `RETRY_EXHAUSTED` alert and was stored whole in the `infra-trigger-exhausted` job row.** The error is now cut to 1 KB in both, so the message's closing hint to submit a `RERUN_REQUEST` is not cut off.
- **Slack alerts let some line-breaking and text-direction characters through.** Only the C0 controls (newlines and tabs among them) and DEL became spaces. The C1 controls (U+0080 to U+009F), the line and paragraph separators (U+2028, U+2029) and the bidirectional controls (such as U+202E) now do too.
- **Slack alerts for some failures and warnings carried the info icon.** `RELATIVE_SLA_BREACH`, `IRREGULAR_SCHEDULE_MISSED`, `POST_RUN_FAILED`, `POST_RUN_DRIFT`, `BASELINE_CAPTURE_FAILED` and `INFRA_ALARM` now get the red circle, and `RELATIVE_SLA_WARNING` the yellow one.
- **Slack alerts without a run date (`INFRA_ALARM`, `CONFIG_INVALID`) were hidden in one old thread per pipeline.** Each was a reply to the pipeline's first such alert until that thread's record expired (90 days by default). `CONFIG_INVALID` alerts share one thread per pipeline and UTC day, and the replies also show in the channel. Each `INFRA_ALARM` posts in the channel without a thread.
- **After `slack_channel_id` changed, alerts were still sent to the new channel as replies to threads saved in the old one.** A saved thread is now used only in its own channel; each thread starts again in the new channel with its next alert.
- **`events_table_ttl_days` of 0 or less was accepted.** The alert-dispatcher then saved thread records that were already expired, so DynamoDB could delete one at any time and split a run date's alerts across threads. Terraform now rejects the value, and the alert-dispatcher reads an `EVENTS_TTL_DAYS` of 0 or less as 90, as the event-sink does.
- **A Slack outage or rate limit longer than about two minutes left alerts in the DLQ, never posted.** A post was tried three times, 60 seconds apart, and the `Retry-After` of a rate-limited response was not read. An alert is now tried 10 times over about 90 to 135 minutes, with waits of 60 seconds doubling to 15 minutes plus jitter, or Slack's `Retry-After` (up to an hour) when that is longer. `terraform apply` makes every change needed. The alert queue's visibility timeout becomes 180 seconds and its `maxReceiveCount` 10. The alert-dispatcher gets `sqs:ChangeMessageVisibility` on that queue and the `ALERT_QUEUE_URL` variable, without which it does not start.
- **The events table dropped each event's details.** A row kept the message, the run date and the time, but not the run ID, cutoff, retry counts, drift figures or anything else in the event's `detail`. These are now stored in the row's `detail` map.
- **Two events of one type for one pipeline in the same millisecond were one row in the events table: the second replaced the first.** Each now has its own row, and an event delivered more than once is still one row.
- **`INFRA_ALARM` rows carried the time the event-sink wrote them, so an alarm event delivered twice was two rows.** They now carry the time of the alarm's state change.
- **An event the event-sink could not write was lost.** After Lambda's two retries only the function's error alarm showed it. Such an event, or one that exceeds the maximum event age, now goes to the SQS queue `{env}-interlock-event-sink-dlq`, which keeps it for 14 days and has a depth alarm (`{env}-interlock-dlq-event_sink-depth`). The event-sink role gets `sqs:SendMessage` on that queue only. The Terraform deployment docs describe how to write the event later. The watchdog has no such queue: its scheduled ticks carry no data, the next tick repeats the work, and a failed pass already raises its error alarm.
- **SLA events did not say what deadline they were about.** A scheduled `SLA_WARNING` carried `breachAt` but no deadline, and a scheduled `SLA_BREACH` neither. `SLA_MET` and the `SLA_BREACH` sent when a run ends had no details, so Slack never showed a deadline line for any of them. Scheduled ones now carry `deadline` (as configured), `timezone` and `breachAt`. Those sent when a run ends carry `source` (`cancel`), `breachAt` and the run's `status`: the one the state machine passes, else the trigger row's when it could be read. They also carry `deadline` and `timezone`, or `maxDuration` and `sensorArrivalAt` when a relative SLA decided the verdict. Slack shows `Deadline 06:00 America/New_York (2026-03-01T11:00:00Z)`, and for those sent when a run ends the status and source too. SLA schedules created before the upgrade keep their old payload, so their alerts have the old details.
- **An alert EventBridge could not deliver to the alert queue was dropped without an alarm**, for example when a customer KMS key's policy does not let `events.amazonaws.com` use it. The `alert_events` and `cw_alarm_alert` rules now each have a `FailedInvocations` alarm (`{env}-interlock-rule-<rule>-failed-invocations`). When the key is the cause, the Slack message of the `{env}-interlock-component-alerting` composite these alarms raise is blocked the same way. It still reaches the events table and the `critical` SNS topics.
- **Interlock's own control rows were never deleted, so every evaluation and watchdog pass, which reads a pipeline's whole `SENSOR#` prefix, read more of them each day.** The `SENSOR#` rows Interlock writes (`schedule-missed-check#`, `irregular-missed-check#`, `postrun-check#`, `relative-sla-warning-check#`, `relative-sla-breach-check#`, `first-sensor-arrival#` and `postrun-baseline#`) and its `late-data` and `data-drift` `RERUN_REQUEST#` rows now carry a `ttl` 31 days after their latest write: the longest post-run watch window (720h) plus a day. Rows written before the upgrade have no `ttl` and stay; delete the rows under those `SENSOR#` prefixes, and old `late-data` and `data-drift` `RERUN_REQUEST#` rows, by hand if wanted. Rows a team writes get no `ttl` from Interlock; the shared-deployment guide suggests setting one on per-period sensors and manual rerun requests. A rerun started more than 31 days after a date's first sensor arrival now records a new arrival, so its relative SLA is measured from the rerun; before, the run ended in an `SLA_BREACH` measured from the original arrival.
- **The stream-router, orchestrator and watchdog roles could read the events table, and the first two could also write it, though none of them uses it; the watchdog could also read the rerun table, which it never reads.** The stream-router and orchestrator DynamoDB policy now covers the control, joblog and rerun tables and their indexes only, and the watchdog reads only the control and joblog tables and their indexes; the event-sink and alert-dispatcher keep their events table access.
- **A first `terraform apply` could fail on the event bus policy, and that policy let all six Lambda roles put events on the Interlock bus, though only the stream-router, orchestrator, sla-monitor and watchdog publish.** The policy named roles created in the same apply, so EventBridge could reject it as an invalid principal until IAM propagated the roles; a second apply succeeded. In one account a resource policy that names a role also grants access on its own, so the event-sink and alert-dispatcher could have published forged events. The module creates no bus resource policy any more: only the four publishing roles hold `events:PutEvents`, through their role policies, which is enough within one account, and a first apply completes in one pass. On an existing stack `terraform apply` deletes the bus policy.
- **The LocalStack quick start deployed Lambdas that could not run.** `localstack-up` started LocalStack without the Docker socket, so it could not start Lambda containers, and did not give it the network name `localstack` that the Lambdas' endpoint uses. The smoke check only listed resources, so it passed anyway. LocalStack now gets the socket and the alias `localstack` on `interlock-net`, the smoke check invokes the watchdog and fails on an error, and `localstack-down` also removes every container on `interlock-net`, including the Lambda containers LocalStack started. The watchdog also gets `SKIP_SCHEDULER=true` there, as sla-monitor does, since LocalStack Community has no EventBridge Scheduler and its schedule calls failed.
- **A pipeline config with no `job.type` passed validation, and every run it started failed at launch.** The orchestrator could not start a job without a type (`unsupported trigger type:`), the Trigger state retried, and the date ended `FAILED_FINAL` with `RETRY_EXHAUSTED`. Validation rejects such a config with `job.type is required` when it loads: the pipeline is skipped and reported as `CONFIG_INVALID`. A dry-run config without a type gets the same error in place of `dryRun requires job.type to be configured`.

### Known limits

- An event the `all-events` or `cw-alarm-log` rule cannot send to `{env}-interlock-event-sink-delivery-dlq` is dropped and shows only in the rule's `InvocationsFailedToBeSentToDlq` metric, which has no alarm.
- The `alert-events`, `cw-alarm-alert` and `sns-<level>` rules have no DLQ: an alert EventBridge cannot deliver is dropped, and the rule's `FailedInvocations` alarm is the only sign.
- SLA schedules created before the upgrade have no DLQ and carry the old payload until they fire.
- A date that no watchdog pass schedules in the 6 hours before its SLA warning gets no `SLA_WARNING`, nor `SLA_BREACH` if the gap lasts until the breach.
- A watchdog outage of more than 24 hours past a post-run sensor deadline or a relative SLA breach loses that `POST_RUN_SENSOR_MISSING` or `RELATIVE_SLA_BREACH`.
- A missed inclusion date older than 8 days is not reported, and a ready sensor with no trigger row for a date more than 8 days past its cutoff is closed only when the sensor is written again.
- A criticality change reaches events within 5 minutes, and until then a pipeline can publish at its old level.
- A mapping row written by hand skips the plan-time checks.
- A second alarm of a component going to `ALARM` while its composite is in `ALARM` sends no new notification.
- Changing a trigger's URL while a run is polling stops that run's polls until the state machine times out.

### Dependencies

- `github.com/oklog/ulid/v2` removed, with the dead-letter queue and audit tracker packages
- `golang.org/x/sync` removed, with the worker pool

## [0.11.0] - 2026-11-18

### Upgrading from 0.10.0

Pipeline configs ship with `terraform apply` (`deploy/terraform/config_loader.tf`), so edit them before or with the apply. A config that fails the new validation is rejected as `CONFIG_INVALID`, and that pipeline stops running until it is fixed.

**Edit pipeline files.**

1. Rename `schedule.trigger.deadline` to `schedule.trigger.cutoff`; the old key is ignored, leaving no cutoff. The value must be `HH:MM` with a two-digit hour or `:MM` (0.10.0 accepted `9:30`). A daily cutoff on a later day than the run date needs `cutoffDayOffset` (0 to 7).
2. Add `sla.deadlineDayOffset: 1` to a sensor-triggered pipeline that relied on 0.10.0 moving its daily deadline to the next day. The default is 0, the execution date.
3. Remove `schedule.time` from cron pipelines (it rejects the config with `schedule.cron`), and check that `schedule.cron` is five-field cron.
4. After the apply, late data, drift, the post-run checks and automatic reruns are acted on only for `postRun.watchWindow` (default `4h`) after a run completes, for every pipeline. Set a longer `watchWindow` on a pipeline that needs more.
5. With post-run `rules`, a config whose effective `postRun.sensorTimeout` (default `2h`) exceeds the effective `watchWindow` (default `4h`) is rejected, so a pipeline with a sensor timeout above `4h` must set `watchWindow`. `sensorTimeout` must be positive.
6. With `sla.maxDuration`, keep `sla.expectedDuration` positive and below it.
7. Use IANA zone names in `schedule.timezone` and `sla.timezone`. An unknown name or `Local` rejects the config; empty is UTC.
8. Move `job.type: command` jobs to `http` or `lambda`; `command`, or any unknown type, rejects the config.
9. Keep `pipeline.id` to 1 to 31 characters of `A-Za-z0-9_-` and name each pipeline file after it, or the config is rejected and `terraform plan` fails.

**Change jobs, sensors and event consumers.**

10. Make each `http` job write a `JOB#<scheduleId>#<date>#<unix millis>` row with `event` and the `runId` from `X-Interlock-Run-Id` to the joblog table (`dynamodb:PutItem`). A 2xx only means accepted; with no row the run times out after `job.jobPollWindowSeconds`.
11. Put the run date in the trigger sensor's `date` field for a pipeline with `schedule.cron` and `schedule.trigger`. Reconciliation now covers cron pipelines, and a passing sensor without `date` runs for today's UTC date, so it starts a new run each UTC day.
12. Update event consumers: `JOB_POLL_EXHAUSTED` is gone (a closed poll window is `JOB_FAILED`); exhaustion before the cutoff publishes `EVALUATION_RELEASED`, not `VALIDATION_EXHAUSTED`; `SENSOR_DEADLINE_EXPIRED` has `cutoff`/`cutoffAt` instead of `triggerDeadline`; `SCHEDULE_MISSED` has `cron`/`startBy` instead of `expectedTime`. Retries are named `<execution>-r<N>` and requested reruns `<pipeline>-<schedule>-<date>-rerun<attempt>-<unix>`.

**Build and apply.**

13. Build with Go 1.26 and `deploy/build.sh`, then `terraform apply`; no variable was added or renamed, and one apply updates every Lambda, the state machine and the pipeline configs together. The apply grants the watchdog `dynamodb:DeleteItem` and the orchestrator `states:StartExecution` (with `STATE_MACHINE_ARN`, now required at startup), filters the stream mappings, adds `CONFIG_INVALID` to the alert rule, and replaces the two iterator-age alarms with one that may page at once on an existing backlog. `slack_channel_id` is required once `slack_bot_token` or `slack_secret_arn` is set.
14. Apply while no runs are in flight, or expect this: an execution keeps the definition it started with, and a 0.10.0 execution's CompleteTrigger passes no `runId` or `executionName`, so a job that fails in a run straddling the apply is not retried. With the default `job.maxRetries: 0` the date ends `FAILED_FINAL` with `RETRY_EXHAUSTED`; with `maxRetries` above 0 the execution ends in `CompleteTriggerFailed`, leaving the trigger row `RUNNING` until `SFN_TIMEOUT`.
15. In a staged or manual deploy, update the orchestrator with or before the stream-router. A date completed by 0.10.0 has no `completedAt`, so late data and drift for it are ignored.
16. Tear down and redeploy an existing LocalStack stack (`make -f deploy/localstack/Makefile localstack-teardown localstack-deploy`); its deploy adds the stream filters only when it creates a mapping.

**After the apply.**

17. Write a `PK=PIPELINE#<id>`, `SK=RUN#<runKey>` row (`YYYY-MM-DD`, or `YYYY-MM-DDThh` for hourly `:MM` deadlines and cutoffs, optional `ttl`) to the control table for each run date you expect; your process writes them, not Interlock. The watchdog reads rows from 8 days before to 2 days after the current UTC date, so write each one before that date's first deadline, start-by or cutoff, and the first ones before the first run date you want covered. Without them there are no proactive SLA alerts, no `SCHEDULE_MISSED` and no watchdog cutoff check.

### Added

- **Expected run dates.** The watchdog reads `RUN#<runKey>` rows from 8 days before to 2 days after the current UTC date for the SLA schedules, the cron start-by check and the cutoff check. A malformed key is skipped with a warning, a key of the other cadence is ignored, and the stream-router ignores the rows. New `types.RunSK`.
- **Post-run watch window.** complete-trigger records `completedAt` (RFC3339 UTC) on the trigger row, replaced by a rerun's completion, and `postRun.watchWindow` (above 0, at most `720h`, default `4h`) sets how long after it the date is watched. New `types.DefaultPostRunWatchWindow`, `types.DefaultPostRunSensorTimeout` (`2h`), `ControlRecord.CompletedAt` and `ControlRecord.StartedAt`.
- **`EVALUATION_RELEASED`** (not on the alert rule) and the `evaluation-released` job event, for a date released before its cutoff. New `types.EventEvaluationReleased` and `types.JobEventEvaluationReleased`.
- **`CONFIG_INVALID` alert.** The watchdog publishes it for each rejected `CONFIG` row, with `reason` and `hash` in its detail, once per broken config version and day and at most 20 per pass; a failed publish is retried on the next pass.

### Changed (BREAKING)

- **`schedule.trigger.cutoff` (was `deadline`) is the latest time a run date may start.** A daily `HH:MM` cutoff falls on the run date plus `cutoffDayOffset` days (0 to 7, default 0) in `schedule.timezone`, else `sla.timezone`, else UTC; an hourly `:MM` cutoff falls in the hour after the run's hour. A time in a DST gap moves to the gap's end, a repeated time to its first occurrence. The cutoff must be `HH:MM` or `:MM`, and a non-zero offset is rejected with an hourly cutoff or without a cutoff.
- **Nothing starts for a date past its cutoff.** The stream-router and the watchdog's reconciliation start nothing, and close a date without a trigger row as `FAILED_FINAL` with one `SENSOR_DEADLINE_EXPIRED`; the watchdog closes each unstarted `RUN#` date the same way, and a run still evaluating at the cutoff is not launched. The alert carries `cutoff`, `cutoffAt` and its `source`. Excluded dates and dates whose job ran are left alone, and a `RERUN_REQUEST` still runs after the cutoff.
- **Evaluation that runs out before the cutoff releases the date.** The trigger row is deleted and `EVALUATION_RELEASED` published, so the next trigger sensor write or watchdog pass starts evaluation again, and the date's SLA alerts still fire. Without a cutoff for the date, or for a rerun, exhaustion publishes `VALIDATION_EXHAUSTED` and sets `FAILED_FINAL`.
- **`schedule.cron` is a start-by time per `RUN#` date.** Once the cron's first fire in the date's local day (or hour) passes with no job launched and the run not finished, the watchdog publishes `SCHEDULE_MISSED` once, with `cron`, `startBy` and `actionHint`. A run counts as started when its job launches (`startedAt` on the trigger row), not when evaluation begins.
- **Proactive SLA alerts follow `RUN#` rows.** The watchdog schedules the warning and breach only for `RUN#` dates whose breach is ahead and whose run has not finished, instead of guessing the date from the clock.
- **`sla.deadlineDayOffset` sets the deadline's day.** A daily deadline falls on the execution date plus `deadlineDayOffset` days (0 to 7, default 0) for every pipeline, in the SLA schedules, the end-of-run verdict and the dry-run projection. A non-zero offset is rejected with an hourly `:MM` deadline or without `sla.deadline`.
- **Late data, drift and the post-run checks act only inside the watch window.** After `completedAt` plus `postRun.watchWindow`, or for a `COMPLETED` row without `completedAt`, a trigger or post-run sensor is logged as ignored and an automatic (`late-data`, `data-drift`) rerun request is skipped. Manual reruns, inflight drift and dry-run pipelines are not bounded. `POST_RUN_SENSOR_MISSING` counts `sensorTimeout` from `completedAt`.
- **Sensor-trigger reconciliation covers cron pipelines.** 0.10.0 skipped pipelines with `schedule.cron`; now missed stream records are healed (`TRIGGER_RECOVERED`) and released dates restart (`JOB_TRIGGERED`, `source: reconciliation`) for them too. A trigger sensor without a `date` field takes today's UTC date, so one that keeps passing starts each new day's run after UTC midnight; put the run date in `date`.
- **HTTP jobs report their own result.** The run stays `RUNNING` until the job writes a `JOB#` row with its `runId` or the job poll window closes. Each request carries `X-Interlock-Pipeline-Id`, `X-Interlock-Schedule-Id`, `X-Interlock-Date` and `X-Interlock-Run-Id`; the matching `${INTERLOCK_*}` variables expand in body and headers, and the default body gains those four fields.
- **Time zones must be IANA names.** An unknown `schedule.timezone` or `sla.timezone`, or `Local`, rejects the config; 0.10.0 fell back to UTC silently.
- **`schedule.cron` is validated.** It must be standard five-field cron (day of week 0 to 6); `L`, `W`, `#`, a sixth field, descriptors such as `@daily` and a `TZ=` prefix are rejected, and so is `schedule.time` alongside it. New `validation.ParseCron`.
- **Post-run and relative SLA durations are validated.** `postRun.sensorTimeout` must be positive and, with post-run `rules`, at most the effective `postRun.watchWindow`. With `sla.maxDuration`, `sla.expectedDuration` must be positive and below it.
- **Pipeline IDs must fit the names built from them.** `pipeline.id` must be 1 to 31 characters of `A-Za-z0-9_-` (`validation.MaxPipelineIDLen`) and match its `PIPELINE#<id>` key, and Terraform fails `plan` when a file's name differs from its `pipeline.id`.

### Changed

- **The run's CompleteTrigger is the only thing that retries a failed job.** It reads the run's own row (`PERMANENT` uses `maxCodeRetries`), counts attempts from the execution name, and starts `<execution>-r<N>` with the SLA schedules kept, or ends with `FAILED_FINAL` and `RETRY_EXHAUSTED` (`PIPELINE_EXCLUDED` for an excluded date, `INFRA_FAILURE` when the retry cannot start). A requested rerun or reconciler start gets a fresh `maxRetries`. The stream-router starts nothing for `fail` or `timeout` rows.
- **Dry-run failure answers mirror CompleteTrigger.** `DRY_RUN_WOULD_RETRY` and `DRY_RUN_RETRY_EXHAUSTED` check the excluded date first, use the failed row's category, and report `retries: 0`.
- **A closed job poll window writes a `timeout` row** and retries like any timeout. The stream-router publishes `JOB_FAILED` once per new `fail` or `timeout` row (`error` cut to 2 KB, plus `runId` and `category`) and `JOB_COMPLETED` per new `success` row, for a date with a trigger row.
- **Rerun names carry the attempt:** `<pipeline>-<schedule>-<date>-rerun<attempt>-<unix>`, so two reruns in the same second no longer collide. Execution and SLA schedule names are no longer truncated or hashed.

### Removed

- **The `command` trigger type** (`types.TriggerCommand`, `types.CommandTriggerConfig`), which ran a binary named in the config with the orchestrator's role.
- **`JOB_POLL_EXHAUSTED` and the `job-poll-exhausted` job event** (`types.EventJobPollExhausted`, `types.JobEventJobPollExhausted`), also from the alert rule.
- **`TriggerCondition.Deadline`**, replaced by `Cutoff`.

### Fixed

- **Time zones load on any Lambda runtime image.** `pkg/validation`, which every Lambda links, imports `time/tzdata`.
- **One bad pipeline config no longer stops every pipeline.** The config scan skips a row that does not parse or validate, logs it with its PK, reason and hash, and keeps the rest; every Lambda sees the same accepted set.
- **`RELATIVE_SLA_WARNING` is published** once at first sensor arrival + `maxDuration` - `expectedDuration` (75% of `maxDuration` without `expectedDuration`). It and `RELATIVE_SLA_BREACH` are marked sent only after a successful publish, so a failed one is retried.
- **SLA alerts continue while a failed job is retried**, and the watchdog no longer recreates a warning schedule whose time has passed.
- **An exhausted evaluation ends cleanly.** It no longer leaves the trigger row `RUNNING` (and a later `SFN_TIMEOUT`) or runs the SLA cancel step; unfired SLA schedules still fire, and sla-monitor suppresses them for a `FAILED_FINAL` date.
- **A `lambda` job whose function returns an error is a job failure:** a `fail` row with category `PERMANENT`, `JOB_FAILED`, and retries under `maxCodeRetries` (default 1). Only a failed Invoke uses the Trigger state's `trigger_max_attempts` retries.
- **A rerun reads its own job result**, the newest `success`, `fail` or `timeout` row with its `runId`, not the previous attempt's. A `lambda` job's `success` row carries the execution name as `runId` instead of `sync`.
- **Slack alerts keep their message line**, escape mrkdwn, turn control characters into spaces, and stay within 2900 characters.
- **SLA schedule names fit EventBridge Scheduler limits**, so a long pipeline ID no longer loses its SLA alerts. A malformed `RERUN_REQUEST#` row is skipped with a warning instead of retried.
- **`deploy/build.sh` writes the `deploy/dist/<handler>.zip` files Terraform reads.**
- **The watchdog can release trigger locks** (`dynamodb:DeleteItem` on the control table).
- **alert-dispatcher runs in logging-only mode without a Slack token** instead of crash-looping.
- **The stream iterator-age alarm receives data:** one `<environment>-interlock-stream-router-iterator-age` alarm replaces two that had a dimension with no data.
- **The stream-router reports failed records by `SequenceNumber`**, so Lambda no longer retries the whole batch.
- **The stream-router ignores REMOVE records** except a deleted `CONFIG` row, and the event source mappings filter them out. Deleting a `RERUN_REQUEST#` or `SENSOR#` row no longer starts a rerun or a post-run verdict. The LocalStack deploy adds its filters only when it creates a mapping.

### Known limits

- The relative SLA checks only daily run dates for today and yesterday (UTC).
- `POST_RUN_SENSOR_MISSING` checks only today's UTC daily trigger row.
- A cutoff applies only to a run key of its cadence (`YYYY-MM-DD` for `HH:MM`, `YYYY-MM-DDThh` for `:MM`).
- A cutoff alert for a run still evaluating can come up to one `evaluation.interval` late.
- A `RERUN_REQUEST` for a released date before its cutoff is refused with `INFRA_FAILURE` ("lock reset failed"); write the sensor again.
- A released date without a `RUN#` row whose sensor stops passing gets no final alert until a passing sensor closes it after the cutoff.
- When `VALIDATION_EXHAUSTED` or `SENSOR_DEADLINE_EXPIRED` cannot be published through the step's retries, the row stays `RUNNING` until the watchdog's `SFN_TIMEOUT`.
- A retry after a `VALIDATION_EXHAUSTED` publish that succeeded but whose status write failed sends the alert twice.
- Partial batch reporting still redelivers the failed record and every later one in the batch.

### Dependencies

- Go 1.26 (`go.mod`)
- `github.com/robfig/cron/v3` v3.0.1 (new, `pkg/validation`)
- `go.opentelemetry.io/otel` v1.47.0, `otlptracegrpc` v1.45.0
- `google.golang.org/grpc` v1.83.2 (indirect)

## [0.10.0] - 2026-09-12

### Added

- **LocalStack Community deployment** (`deploy/localstack/`) — Build script (auto-detects host arch arm64/amd64), Python deploy script using boto3 to match production Terraform resource shape, and Makefile targets for full local E2E testing. Creates DynamoDB tables with streams, EventBridge custom bus + rules, SQS alert queue, 6 Lambda functions, Step Functions state machine, IAM dummy roles, and event source mappings. Enables running real interlock Lambdas locally against LocalStack for integration testing without AWS costs.
- **`SKIP_SCHEDULER` env var** — `sla-monitor` Lambda no-ops EventBridge Scheduler calls (`CreateSchedule`, `DeleteSchedule`) when `SKIP_SCHEDULER=true`. Allows deployment to LocalStack Community (Scheduler is Pro-only) while preserving production behavior. Guards applied in `internal/lambda/sla_monitor.go`, `internal/lambda/sla/`, and `internal/lambda/watchdog/`.
- **Dead-letter queue subsystem** (`internal/dlq/`) — Typed error classification (transient vs permanent), SQS routing with slog fallback when SQS is unreachable, ULID-based record IDs, and per-record metrics counter interface. Includes no-op router for testing and dry-run modes.
- **Stream batch handler** (`internal/handler/`) — Implements AWS `ReportBatchItemFailures` for partial batch processing. Uses `SequenceNumber` (not `EventID`) per AWS contract. Enforces accounting invariant: processed + dlq_routed + batch_failures == total.
- **Lambda context middleware** (`internal/aws/lambda/`) — Derives `context.WithTimeout` from Lambda's remaining execution time minus a configurable safety buffer (default 500ms). Floors at 50ms to prevent zero/negative timeouts.
- **OpenTelemetry initialization** (`internal/telemetry/`) — OTLP gRPC trace and metric exporters with graceful no-op fallback when `OTEL_EXPORTER_OTLP_ENDPOINT` is unset. Defines 6 application metrics: records processed, stage duration, rules evaluated, DLQ routed, worker pool active, circuit breaker state.
- **Structured logging with correlation IDs** (`internal/telemetry/`) — slog handler wrapper that injects `correlation_id` from context into every log record. JSON output with source location.
- **Circuit breaker for HTTP evaluators** (`internal/client/`) — Wraps external HTTP calls with `sony/gobreaker`. Configurable trip thresholds, nil-safe defaults, and state introspection.
- **Exponential backoff retry** (`internal/resilience/`) — Context-aware retry with jitter clamping to [0, 1], proper `time.NewTimer` cleanup (no timer leaks), and configurable max retries/delay.
- **Bounded worker pool** (`internal/concurrency/`) — Thin wrapper around `errgroup` + `semaphore.Weighted` for bounded concurrent processing within Lambda executions.
- **CI quality gates** — Makefile `audit` target using `golangci-lint` (reads `.golangci.yml`) and `go test -race`. GitHub Actions workflow updated to use `make audit` as a blocking gate.
- **DLQ audit tracker** (`internal/audit/`) — Record lifecycle tracking with RWMutex-protected state map, valid transition enforcement (PENDING→ACKED/REJECTED), duplicate detection, and reconciliation reporting for data loss detection.
- **Hardening config** (`internal/config/`) — Centralized env-var-based configuration for timeouts, worker pools, DLQ, and circuit breaker thresholds with validation at startup.
- **Pipeline stage decorators** (`internal/pipeline/`) — Composable `WithTimeout` and `Compose` decorators for pipeline stage wrapping. Context pre-cancellation check avoids unnecessary goroutine allocation.
- **Serverless health checks** (`internal/handler/`) — EventBridge `__ping__` handler with pluggable `HealthChecker` interface returning provider connectivity status.
- **CPU profiler** (`internal/handler/`) — Captures pprof CPU profiles on `__profile__` payloads and uploads to S3 with collision-resistant timestamped keys.
- **Integration and fault injection tests** (`tests/integration/`) — Mixed-batch stream processing, DLQ router failures, circuit breaker state transitions, retry exhaustion, and context cancellation under fault injection.

### Changed

- **HTTP trigger retry** — `ExecuteHTTP` retries transient failures (5xx, network errors) with exponential backoff. Request body resets between attempts. Permanent errors (4xx) skip retry.
- **Alert dispatcher circuit breaker** — Slack HTTP client wrapped with gobreaker to prevent cascade during Slack outages.
- **Stream router correlation IDs** — Per-record correlation IDs injected into context for structured log tracing across services.
- **Telemetry flush per invocation** — OTel providers flush (not shutdown) per Lambda invocation to survive environment reuse across warm starts.

### Fixed

- **SFN SLA cancel states no longer fail with `States.Runtime`** — `CancelSLASchedules` and `CancelSLAOnCompleteTriggerFailure` referenced `$.config.sla.deadline`, `$.config.sla.expectedDuration`, `$.config.sla.maxDuration` and `$.sensorArrivalAt`, but `types.SLAConfig` marks every field `omitempty`, so an absolute-only SLA never emitted `maxDuration`, a relative-only SLA never emitted `deadline`, and `sensorArrivalAt` was usually absent. The resulting `States.Runtime` is not retriable and is not caught by `Catch: ["States.ALL"]`, so every SLA-configured execution failed after `CompleteTrigger`. The SFN input now uses dedicated `SFNInput`/`SFNConfig`/`SFNSLA` types that always emit those keys, and both cancel states now forward `timezone` so `handleSLACancel` recomputes deadlines in the configured zone.
- **Trigger run IDs are extracted for every trigger type** — `ExtractRunID` only matched `runId`, `jobRunId`, `glue_job_run_id`, `executionArn`, `stepId` and `dagRunId`, while the step-function, EMR, EMR Serverless, Airflow and Databricks executors emit `sfn_execution_arn`, `emr_step_id`, `emr_sl_job_run_id`, `airflow_dag_run_id` and `databricks_run_id`. The empty run ID was then omitted from the Lambda result and the `CheckJob` state raised `States.Runtime` after the external job had already been launched. `OrchestratorOutput.RunID` is now always marshaled and an empty metadata map takes the sync-sentinel path.
- **Absolute SLA deadlines are anchored to the execution date** — `CalculateAbsoluteDeadline` rolled an explicit execution date forward by 24h (or 1h for `:MM` deadlines) whenever the deadline had already passed. `sla-monitor` `cancel` therefore published `SLA_MET` for runs that finished late, the `reconcile` breach branch was unreachable, and the watchdog scheduled breach alerts a day late. Roll-forward now applies only when no execution date is supplied, and uses `AddDate` so the wall-clock time survives DST transitions.
- **Orchestrator evaluate/trigger results satisfy the state machine contract** — `handleEvaluate` returned a result without `status` on storage failures, so the `IsReady` Choice dereferenced a missing `$.evaluateResult.status`; it now always emits a status. `handleTrigger` returned a partial result with a nil error on configuration failures, so `HasTriggerResult` saw `IsPresent=true` and `CheckJob` dereferenced a missing `runId`, killing the execution with the `TRIGGER#` lock stuck in `RUNNING` until TTL; those paths now return a Lambda error so `Trigger`'s Retry/Catch routes to `TriggerRetryExhausted`, which releases the lock.
- **Time-dependent tests** — `TestSLAMonitor_Calculate_ReturnsRFC3339` (failing since 2026-06-16), `TestSLAMonitor_Reconcile_ReturnsDeadlines`, `TestSLAMonitor_Cancel_RecalculatesWhenTimesNotProvided` and three watchdog proactive-SLA tests now inject `Deps.NowFunc` instead of relying on the wall clock.
- **SLA cancel verdict uses the T+1 date for sensor-triggered daily pipelines** — `handleSLACancel` and the dry-run SLA projection recomputed the absolute deadline from `input.Date`/`date` (the data date D), but sensor-triggered daily pipelines run T+1 — data for date D arrives on D+1, and the watchdog's proactive SLA scheduling already anchors the deadline to D+1. Now that an explicit date no longer rolls forward when its deadline has passed, `cancel` published a false `SLA_BREACH` for pipelines that finished on D+1 before their deadline. The new `internal/lambda.ResolveSLADate` centralizes the watchdog's T+1 rule (cron pipelines and hourly `:MM` deadlines are unaffected) and is now shared by the watchdog, `sla.handleSLACancel`, and `stream.publishDryRunSLAProjection`. `orchestrator.handleEvaluate` storage failures (`GetConfig` error, config not found, `GetAllSensors` error) are now also logged at error level instead of surfacing only in the returned `status: "error"` payload.

**Release notes**: verdicts for pipelines with a non-UTC `sla.timezone` are now computed in that zone; absolute SLA deadlines no longer roll forward to the next day when past; in-flight executions started before deploy are unaffected by the state-machine change; the sla-monitor `reconcile` mode has no production invoker today and is not a safety net for deadlines missed while the watchdog was down.

### Dependencies

- `go.opentelemetry.io/otel` v1.43.0 (traces + metrics)
- `go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc` (OTLP gRPC trace export)
- `go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetricgrpc` (OTLP gRPC metric export)
- `github.com/sony/gobreaker` (circuit breaker)
- `github.com/oklog/ulid/v2` (DLQ record IDs)
- `golang.org/x/sync` (errgroup + semaphore for worker pool)

## [0.9.4] - 2026-03-29

### Refactored

- **Split `internal/lambda/` into handler-aligned sub-packages** — Monolithic package replaced with focused sub-packages: `orchestrator/`, `stream/`, `watchdog/`, `sla/`, `alert/`, `sink/`.
- **Extracted shared utilities into focused root files** — Common logic moved to dedicated files: publish, date, exclusion, sensor, schedule, config, terminal.
- **Trigger config registry** — Replaced `buildTriggerConfig` switch statement with generic registry map (`trigger_registry.go`).
- **SLA deadline calculations wired through `pkg/sla/`** — Pure functions for SLA deadline resolution, decoupled from Lambda handler context.

### Added

- **`pkg/sla/` package** — Pure SLA deadline calculation functions usable across packages.
- **`PipelineConfig.DeepCopy()` method** — Safe config cache isolation without JSON marshal/unmarshal roundtrip.
- **`EventWatchdogDegraded` event type** — Watchdog health observability event for degraded-state detection.
- **Smoke tests for all 6 `cmd/lambda/` packages** — `ValidateEnv` coverage for every Lambda entry point.

### Fixed

- **`HandleWatchdog` silent error suppression** — Now returns aggregate errors via `errors.Join` instead of silently returning nil.
- **`HandleWatchdog` degraded-state signaling** — Publishes `WATCHDOG_DEGRADED` event when checks fail.
- **Config cache isolation** — Uses typed `DeepCopy()` instead of JSON marshal/unmarshal roundtrip, eliminating silent data loss on unexported fields.

## [0.9.3] - 2026-03-14

### Changed

- **Shared HTTP client construction (DRY-2)** — Extracted `resolveHTTPClient()` replacing identical 7-line blocks in `ExecuteHTTP` and `ExecuteAirflow`.
- **Shared SLA schedule creation loop (DRY-3)** — Extracted `createSLASchedules()` replacing duplicated warning/breach schedule loops in watchdog and sla-monitor.
- **Split watchdog.go into focused files** — 1079-line monolith split into 5 files by domain: stale triggers, missed schedules, SLA alerting, and post-run monitoring (~200 lines each).

### Security

- **Encryption at rest for DynamoDB and SQS** — All DynamoDB tables now explicitly enable server-side encryption. SQS queues (alert queue, alert DLQ, stream-router DLQs) now use KMS encryption. New optional `kms_key_arn` variable for custom CMK when full key control and rotation are needed; defaults to AWS-managed keys (free, no configuration required).
- **SSRF protection on trigger HTTP clients** — Custom `http.Transport` with dial-time IP validation rejects connections to private, loopback, link-local, and multicast addresses. Protects HTTP, Airflow, and Databricks triggers against targeting internal endpoints.
- **EventBridge PutEvents partial failure detection** — `publishEvent` now checks `FailedEntryCount` on the response. Previously, partial failures were silently discarded.
- **Command trigger shell injection eliminated** — Replaced `sh -c` with direct `exec.CommandContext` + `strings.Fields` argument splitting. No shell interpretation of pipes, redirects, or variable expansion.

## [0.9.2] - 2026-03-13

### Fixed

- **Drift detection silently skipped zero values (BUG-1)** — `ExtractFloat` returned 0 for both missing keys and actual zero values, causing the `prevCount > 0` guard to silently skip legitimate transitions like 5000→0 or 0→5000. New `ExtractFloatOk` distinguishes absent from zero. Shared `DetectDrift` function consolidates 3 duplicated drift comparison sites.
- **RemapPerPeriodSensors map mutation during range (BUG-2)** — Adding keys during `range` iteration over a Go map is nondeterministic per the spec. Staging map now collects additions, merged after iteration.
- **Orphaned rerun burns retry budget (BUG-3)** — `handleRerunRequest` wrote the rerun record before acquiring the trigger lock. If lock acquisition failed, the rerun record was left orphaned and permanently consumed retry budget. Reordered to lock-first, then write.
- **Stream router discarded partial batch failures (BUG-4)** — `HandleStreamEvent` returned a single error, causing Lambda to retry the entire batch. Now returns `DynamoDBEventResponse` with per-record `BatchItemFailures` for partial retry via `ReportBatchItemFailures`.
- **SLA_MET published when pipeline never ran (BUG-5)** — `handleSLACancel` published SLA_MET regardless of whether a trigger existed. Now checks for trigger existence first.
- **Trigger deadline used SLA timezone instead of schedule timezone (BUG-6)** — `closeSensorTriggerWindow` read timezone from `cfg.SLA.Timezone` instead of `cfg.Schedule.Timezone`. Falls back to SLA timezone if schedule timezone is not set.
- **Validation mode case-sensitive (BUG-8)** — `EvaluateRules` matched mode with `switch mode` so "any" fell through to the default ALL branch. Now uses `strings.ToUpper(mode)`.
- **Epoch timestamp unit mismatch in rerun freshness (BUG-9)** — `checkSensorFreshness` compared raw epoch values without normalizing units. Timestamps below 1e12 (seconds) are now converted to milliseconds.
- **Post-run baseline field collision (BUG-10)** — Baseline was stored as a flat map, so two rules with the same field name overwrote each other. Now namespaced by rule key. Clean break: existing flat baselines self-heal on next pipeline completion.
- **publishEvent errors silently discarded in SLA reconcile (CQ-5)** — Replaced `_ = publishEvent(...)` with error-logged calls.

### Security

- **lambda_trigger_arns default changed to [] with precondition (SEC-1)** — Wildcard default removed; explicit ARN list required when triggers are enabled.
- **Slack plaintext token deprecation warning (SEC-2)** — Terraform `check` block warns at plan time when plaintext token is used without Secrets Manager.
- **Trigger IAM policy scoping (SEC-4)** — New variables `glue_job_arns`, `emr_cluster_arns`, `emr_serverless_app_arns`, `sfn_trigger_arns` (all default `[]`) with preconditions requiring non-empty values when the corresponding trigger is enabled.
- **EventBridge bus resource policy (SEC-5)** — Restricts PutEvents to Lambda execution roles only.

## [0.9.1] - 2026-03-13

### Added

- **`DRY_RUN_COMPLETED` event** — terminal event that closes the dry-run observation loop for each evaluation period. Published after `DRY_RUN_WOULD_TRIGGER` and `DRY_RUN_SLA_PROJECTION`, carrying the SLA verdict (`met`, `breach`, or `n/a`) so operators can see each period resolve.

### Fixed

- **Dry-run pipelines could start Step Function executions via rerun and job-failure paths** — `handleRerunRequest` and `handleJobFailure` did not check `cfg.DryRun` before calling `startSFNWithName`, allowing rerun requests and job failure retries to start real SFN executions for dry-run pipelines. Added dry-run guards in both handlers and defense-in-depth in `startSFNWithName` to suppress execution unconditionally. Watchdog reconciliation loop now skips dry-run pipelines to prevent orphaned trigger locks.
- **Watchdog scheduled real SLA alerts for dry-run pipelines** — `scheduleSLAAlerts`, `detectMissedSchedules`, `detectMissedInclusionSchedules`, `checkTriggerDeadlines`, `detectMissingPostRunSensors`, and `detectRelativeSLABreaches` all iterated over dry-run pipelines without checking `cfg.DryRun`. This caused EventBridge Scheduler entries for SLA_WARNING/SLA_BREACH, SCHEDULE_MISSED events, and RELATIVE_SLA_BREACH alerts to fire for observation-only pipelines. Added `cfg.DryRun` guard to all six watchdog functions.
- **Duplicate `JOB_COMPLETED` alerts for polled jobs** — `handleCheckJob` in the orchestrator published `JOB_COMPLETED` when polling detected success, but the stream-router's `handleJobSuccess` also published the same event when the JOB# record arrived via DynamoDB stream. Removed the orchestrator emission; the stream-router is now the single canonical source for `JOB_COMPLETED` across all job types.

## [0.9.0] - 2026-03-12

### Added

- **Dry-run / shadow mode** (`dryRun: true`) — observation-only mode for evaluating Interlock against running pipelines without executing jobs. The stream-router evaluates trigger conditions, validation rules, and SLA projections inline, publishing all observations as EventBridge events. No Step Function executions, no job triggers, no rerun requests. New events: `DRY_RUN_WOULD_TRIGGER`, `DRY_RUN_LATE_DATA`, `DRY_RUN_SLA_PROJECTION`, `DRY_RUN_DRIFT`. DRY_RUN# markers stored with 7-day TTL for dedup and late-data detection. Post-run drift detection captures baseline at trigger time and compares when sensors update. SLA projection reuses production `handleSLACalculate` for consistent deadline resolution. Requires `schedule.trigger` and `job.type`. Calendar exclusions honored.
- **`DryRunSK` key helper** for DynamoDB DRY_RUN# sort keys.
- **`WriteDryRunMarker` / `GetDryRunMarker` store methods** with conditional write (idempotent dedup) and consistent read.
- **Config validation** for dry-run: requires both `job.type` and `schedule.trigger`.

## [0.8.0] - 2026-03-10

### Added

- **Inclusion calendar scheduling** (`schedule.include.dates`) — explicit YYYY-MM-DD date lists for pipelines that run on known irregular dates (monthly close, quarterly filing, specific business dates). Mutually exclusive with cron. Watchdog detects missed inclusion dates and publishes `IRREGULAR_SCHEDULE_MISSED` events.
- **Relative SLA** (`sla.maxDuration`) — duration-based SLA for ad-hoc pipelines with no predictable schedule. Clock starts at first sensor arrival and covers the entire lifecycle: evaluation → trigger → job → post-run → completion. Warning at 75% of maxDuration (or `breachAt - expectedDuration` when set). New events: `RELATIVE_SLA_WARNING`, `RELATIVE_SLA_BREACH`.
- **First-sensor-arrival tracking** — stream-router records `first-sensor-arrival#<date>` on lock acquisition (idempotent conditional write). Used as T=0 for relative SLA calculation.
- **Watchdog defense-in-depth for relative SLA** — `detectRelativeSLABreaches` scans pipelines with `maxDuration` config and fires `RELATIVE_SLA_BREACH` if the EventBridge scheduler failed to fire.
- **`WriteSensorIfAbsent` store method** — conditional PutItem that only writes if the key doesn't exist, used for first-sensor-arrival idempotency.
- **Config validation** for new fields: cron/include mutual exclusion, inclusion date format (YYYY-MM-DD), maxDuration format and 24h cap, maxDuration requires trigger.
- **Glue false-success detection** — `verifyGlueRCA` now checks both the RCA insight stream (Check 1) and the driver output stream for ERROR/FATAL log4j severity markers (Check 2). Catches Spark failures that Glue reports as SUCCEEDED when the application framework swallows exceptions.

### Changed

- `SLAConfig.Deadline` and `SLAConfig.ExpectedDuration` are now `omitempty` — relative SLA configs may omit the wall-clock deadline entirely.
- SFN ASL passes `maxDuration` and `sensorArrivalAt` to `CancelSLASchedules` and `CancelSLAOnCompleteTriggerFailure` states.
- sla-monitor `handleSLACalculate` routes to relative path when `MaxDuration` + `SensorArrivalAt` are present.

## [0.7.4] - 2026-03-10

### Fixed

- **False SLA warnings/breaches for sensor-triggered daily pipelines** — `scheduleSLAAlerts` resolved the SLA deadline against today's date, but sensor-triggered daily pipelines run T+1 (data for today completes tomorrow). Between 00:00 UTC and the deadline hour, the breach time landed on the same day instead of the next day, causing premature SLA alerts. The SLA calculation now shifts the deadline date by +1 day for sensor-triggered daily pipelines.

## [0.7.3] - 2026-03-10

### Added

- **Configurable drift detection field** (`PostRunConfig.DriftField`) — specifies which sensor field to compare for post-run drift detection. Defaults to `"sensor_count"` for backward compatibility. Fixes broken drift detection when sensors use a different field name (e.g., `"count"`).

### Fixed

- **Post-run drift detection never fired when sensor field was `count`** — drift comparison was hardcoded to `"sensor_count"` but bronze consumers write `"count"` in hourly-status sensors, causing `ExtractFloat` to return 0 for both baseline and current values. The `prevCount > 0 && currCount > 0` guard silently suppressed all drift detection.
- **Two flaky time-sensitive tests** — `TestSLAMonitor_Reconcile_PastWarningFutureBreach` and `TestWatchdog_MissedSchedule_DetailFields` used real wall-clock time instead of injected `NowFunc`, causing failures depending on time of day.

## [0.7.2] - 2026-03-08

### Added

- **Configurable sensor trigger deadline** (`trigger.deadline`) — closes auto-trigger window after expiry, publishes `SENSOR_DEADLINE_EXPIRED`.
- **TOCTOU-safe `CreateTriggerIfAbsent` store method** using DynamoDB conditional writes.
- **CloudWatch alarms**: Per-function Lambda error alarms, Step Functions failure alarm, DLQ depth alarms (control, joblog, alert queues), and DynamoDB Stream iterator age alarms. All alarm actions conditionally route to an SNS topic via `sns_alarm_topic_arn`.
- **EventBridge input transformers for alarm routing**: CloudWatch alarm state changes are reshaped into `INFRA_ALARM` InterlockEvent format and routed to both event-sink and alert-dispatcher — zero Go code changes required.
- **Lambda concurrency limits**: Per-function reserved concurrent executions via `lambda_concurrency` object variable (defaults: stream-router=10, orchestrator=10, sla-monitor=5, watchdog=2, event-sink=5, alert-dispatcher=3).
- **Secrets Manager Slack token**: `slack_secret_arn` variable enables alert-dispatcher to read the Slack bot token from Secrets Manager instead of an environment variable. Falls back to `SLACK_BOT_TOKEN` env var if not configured.
- **Lambda trigger IAM scoping**: `enable_lambda_trigger` and `lambda_trigger_arns` variables grant orchestrator `lambda:InvokeFunction` permission scoped to specific function ARNs.

### Changed

- **Sensor-triggered pipelines now receive proactive SLA scheduling** (removed cron-only guard).
- **Trigger deadline check extracted into independent `checkTriggerDeadlines` watchdog scan**.
- **Env var expansion restricted to `INTERLOCK_` prefix**: `os.ExpandEnv` in trigger config (Airflow, Databricks, Lambda) now only expands variables prefixed with `INTERLOCK_`, preventing unintended system variable substitution.
- **`time.Now()` → `d.now()` across all handlers**: All Lambda handlers use dependency-injected time for consistent testability.
- **Config cache deep copy via JSON round-trip**: `GetAll()` returns a deep copy preventing callers from mutating shared cache state.
- **Single-instant rule evaluation**: All validation rules within an evaluation cycle use the same timestamp for temporal consistency.

### Fixed

- **Trigger lock release on SFN start failure**: Both rerun and job-failure retry paths release the trigger lock if `StartExecution` fails, preventing permanently stuck pipelines (previously caused 4.5h deadlock).
- **`scheduleSLAAlerts` skip-on-error**: SLA alert scheduling now correctly skips on error instead of falling through to the next handler.
- **9 silent audit write error discards → WARN logging**: All `publishEvent` call sites across stream-router and orchestrator now log errors at WARN level instead of silently discarding them.
- **Missing `EVENTS_TABLE`/`EVENTS_TTL_DAYS` envcheck for alert-dispatcher**: Startup validation now checks for required environment variables.

## [0.7.1] - 2026-03-08

### Fixed

- **Glue RCA false-positive failure classification (Check 2 removed)**: The `verifyGlueRCA` Check 2 filter pattern (`?Exception ?Error ?FATAL ...`) matched benign JVM startup output in Glue's stderr (`/aws-glue/jobs/error`), causing every SUCCEEDED Glue job to be reclassified as FAILED. Classpath entries like `-XX:OnOutOfMemoryError` and Glue's internal `AnalyzerLogHelper` messages contain "Error" as substrings, producing a 100% false positive rate. Removed Check 2 entirely — Check 1 (GlueExceptionAnalysisJobFailed in the RCA log stream) is Glue's purpose-built mechanism for detecting false successes and is sufficient. Post-run validation provides the application-level safety net for data quality issues.

## [0.7.0] - 2026-03-08

### Added

- **Event-driven post-run monitoring**: Post-run drift detection moves from SFN poll loop to DynamoDB Stream processing. When a sensor arrives after job completion, stream-router compares the current sensor value against a date-scoped baseline captured at trigger completion. Drift above a configurable threshold triggers a rerun via the existing circuit breaker. Sensors arriving while a job is still running produce informational drift events only.
- **Configurable drift threshold**: `PostRunConfig.DriftThreshold` (`*float64`) sets the minimum sensor count change to trigger a drift rerun. Defaults to 0 (any change).
- **Watchdog post-run sensor absence detection**: Watchdog detects pipelines that completed without receiving post-run sensor data after a configurable `SensorTimeout` grace period. Publishes `POST_RUN_SENSOR_MISSING` event.
- **Typed trigger errors**: `TriggerError` with `Category` (PERMANENT/TRANSIENT) and `Unwrap()` support. `ClassifyFailure` uses `errors.As` for structured error handling. HTTP triggers return 4xx as PERMANENT, 5xx as TRANSIENT.
- **ConfigCache deep copy**: `GetAll()` returns a deep copy of cached configs, preventing callers from mutating shared cache state.
- **Validation engine string parsing**: `toFloat64` now handles string-typed numeric fields via `strconv.ParseFloat`, enabling `gte`/`lte` rules on sensor data stored as strings.
- **E2E test coverage**: 8 new end-to-end test groups covering rerun budget separation, post-run inflight drift, calendar exclusion skip, hour boundary rollover, concurrent drift dedup, pre-baseline sensor arrival, rerun after TTL expiry, and SLA hourly deadlines.

### Changed

- **Post-run removed from SFN**: 6 ASL states removed (`CheckHasPostRun`, `InitPostRunLoop`, `PostRunEvaluate`, `IsPostRunDone`, `WaitForPostRun`, `IncrementPostRunElapsed`). Job success routes directly to `CompleteTrigger`. State count: 30 → 24.
- **Post-run removed from orchestrator**: `handlePostRun` function and `"post-run"` dispatch case removed. Post-run logic is now entirely stream-based.
- **Watchdog uses dependency-injected time**: `WatchdogNowFunc` package variable replaced with `Deps.NowFunc` for consistent testability across all handlers.
- **Trigger runner context threading**: All AWS SDK client constructors (`getGlueClient`, `getEMRClient`, etc.) accept `context.Context` and pass it through to `aws.LoadDefaultConfig`.
- **SFN execution name truncation**: Execution names are truncated to 80 characters (AWS limit) at all 3 construction sites.
- **Environment variable scoping**: `os.ExpandEnv` in trigger config restricted to `INTERLOCK_` prefixed variables only.

### Fixed

- **Calendar exclusion uses execution date**: `isExcludedDate` checks the job's execution date (not `time.Now()`), preventing incorrect exclusions on re-runs for previous days. Supports both `YYYY-MM-DD` and composite `YYYY-MM-DDTHH` date formats.
- **Atomic lock reset**: `ResetTriggerLock` uses single DynamoDB `UpdateItem` with `attribute_exists(PK)` condition, eliminating the race window between delete and create.
- **Lock release on SFN start failure**: Both rerun and job-failure retry paths release the trigger lock if `StartExecution` fails, preventing permanently stuck pipelines.
- **Terminal trigger status on calendar exclusion**: `handleJobFailure` sets `FAILED_FINAL` instead of leaving the lock in `RUNNING` state to silently expire via TTL.
- **ASL CompleteTrigger failure path**: New `CheckSLAForCompleteTriggerFailure` → `CancelSLAOnCompleteTriggerFailure` → `CompleteTriggerFailed` states ensure SLA schedules are cancelled before entering terminal Fail state.
- **Event ordering**: `RERUN_ACCEPTED` only publishes after `ResetTriggerLock` confirms lock atomicity.
- **New events**: `BASELINE_CAPTURE_FAILED` (baseline capture error), `PIPELINE_EXCLUDED` (calendar exclusion in sensor, rerun, job-failure, and post-run drift paths), `RERUN_ACCEPTED` (audit trail for accepted reruns).
- **publishEvent error logging**: All 17 `publishEvent` call sites across stream-router and orchestrator now log errors at WARN level instead of silently discarding them.
- **SLA monitor error wrapping**: `createOneTimeSchedule` wraps errors with schedule name context via `fmt.Errorf`.
- **HTTP response body sanitization**: Error response bodies truncated to 512 bytes with control characters stripped.
- **DynamoDB table protection**: All 4 tables (control, joblog, events, rerun) now have `deletion_protection_enabled` and point-in-time recovery enabled.

## [0.6.2] - 2026-03-08

### Added

- **Lambda trigger type**: New `TriggerLambda` type for direct AWS Lambda SDK invocation (`RequestResponse`). Includes `LambdaTriggerConfig` with `functionName` and optional `payload` (supports env-var expansion). Non-polling `CheckStatus`. Useful when the orchestrator can invoke Lambda directly instead of going through function URLs.
- **Non-polling trigger synchronous completion**: `handleTrigger` now writes a success joblog entry immediately for non-polling triggers (http, command, lambda) and returns a sentinel `runId` so the Step Functions `CheckJob` JSONPath resolves. Previously, non-polling triggers that succeeded would crash the SFN because `$.triggerResult.runId` was omitted via `omitempty`.

## [0.6.1] - 2026-03-08

### Fixed

- **Glue RCA false-positive failure classification**: `verifyGlueRCA` Check 2 queried `/aws-glue/jobs/error` without a `FilterPattern`, causing benign stderr messages (e.g., `"Preparing ..."`) to be misclassified as failures. Added `FilterPattern` with error indicators (`?Exception ?Error ?FATAL ?Traceback ?OutOfMemoryError ?StackOverflowError`) so only genuine errors trigger failure classification. This prevented unnecessary re-runs that doubled Glue compute.
- **Watchdog date-boundary test flake**: `TerminalTriggerRetainsRecord` E2E test used sensor data without a `date` field, causing `ResolveExecutionDate` to fall back to `time.Now()`. When the calendar date advanced past the hardcoded trigger date, reconciliation resolved to a different date and fired a spurious `TRIGGER_RECOVERED`. Sensor data now includes an explicit date.

## [0.6.0] - 2026-03-07

### Added

- **SFN global timeout**: Step Function definition includes `TimeoutSeconds` (default 4h, configurable via `sfn_timeout_seconds` Terraform variable). Prevents unbounded execution if the orchestrator loop stalls.
- **Configurable trigger retry count**: Trigger state `MaxAttempts` is now driven by `trigger_max_attempts` Terraform variable (default 3, previously hardcoded 4). Reduces retry budget from 4 to 3 attempts.
- **Trigger terminal status lifecycle**: new `CompleteTrigger` ASL state sets trigger row to `COMPLETED` on job success and `FAILED_FINAL` on fail/timeout. New orchestrator `complete-trigger` mode with `Event` input field. Previously `TriggerStatusCompleted` was defined but never written, leaving all triggers stuck at `RUNNING` after SFN completion.
- **Bounded job poll window**: 5 new ASL states implement a time-bounded poll loop. Configurable via `jobPollWindowSeconds` in pipeline config (default: 3600s / 1h). `handleJobPollExhausted` writes a timeout joblog entry, sets trigger to `FAILED_FINAL`, and publishes `JOB_POLL_EXHAUSTED` event. Prevents unbounded `check-job` polling when external jobs hang.
- **Per-source rerun limits**: new `maxDriftReruns`, `maxManualReruns`, and `maxCodeRetries` fields on `JobConfig` with `*int` pointer semantics (nil = default, 0 = disabled). `CountRerunsBySource` filters rerun records by reason prefix, so drift/manual reruns no longer consume the job-failure retry budget.
- **Pipeline config validation**: `ValidatePipelineConfig` enforces bounds on all retry/rerun fields. Stream-router uses `getValidatedConfig` wrapper at all 3 config-read callsites — invalid configs are logged and skipped (fail-open).
- **Failure classification**: `FailureCategory` propagated from `StatusChecker` through `handleCheckJob` to joblog via variadic `WithFailureCategory` option. `handleJobFailure` reads the latest joblog category — `PERMANENT` failures use `maxCodeRetries` budget (default 1), `TRANSIENT`/empty use `maxRetries`. Separates infrastructure flakes from code bugs.
- **Dynamic trigger lock TTL**: `ResolveTriggerLockTTL()` reads `SFN_TIMEOUT_SECONDS` env var and adds a 30-minute buffer (default 4h30m). All 4 `AcquireTriggerLock` callsites use it. Terraform wires the variable to stream-router and watchdog Lambda environments.

### Removed

- Dead `FailureEvaluatorCrash` constant (defined but never referenced)

### Fixed

- **Glue false-success detection**: `checkGlueStatus` now cross-checks the CloudWatch RCA log stream when Glue reports `SUCCEEDED`. Glue can return `SUCCEEDED` via `GetJobRun` when the Spark driver catches a `SparkException` and exits cleanly (exit code 0). The RCA log stream (`{runId}-job-insights-rca-driver`) records `GlueExceptionAnalysisJobFailed` events with the actual failure reason. When detected, the job is reported as failed with the real error (e.g., "No space left on device"). Degrades gracefully if CloudWatch Logs is unavailable.
- **SLA alert suppression for completed pipelines**: `handleSLAFireAlert` checks trigger status before publishing — suppresses warnings/breaches when the pipeline already completed or permanently failed. Watchdog `scheduleSLAAlerts` skips schedule creation for finished pipelines, preventing ghost schedules after `CancelSLASchedules` cleanup.
- **Joblog fallback in SLA guards**: `handleSLAFireAlert` and `scheduleSLAAlerts` check the joblog for terminal events (`success`/`fail`/`timeout`) when the trigger row is nil or `RUNNING`. Covers cron pipelines (no trigger rows), TTL-expired triggers, and the race window before `CompleteTrigger` runs.
- **Watchdog forward-only alerting**: `detectMissedSchedules` now skips cron schedules whose most recent expected fire time is before the Lambda's cold start. Prevents retroactive `SCHEDULE_MISSED` alerts after fresh deploys or redeployments. Uses a `lastCronFire` helper to compute expected fire times from hourly (`MM * * * *`) and daily (`MM HH * * *`) cron patterns.
- **Watchdog reconcile mass-triggering**: `reconcileSensorTriggers` checked only `HasTriggerForDate` before re-triggering. Trigger records have 24h DynamoDB TTL — after expiry, reconcile saw "satisfied sensor + no trigger" and re-triggered completed pipelines. Now checks joblog for terminal events (`success`/`fail`/`timeout`) before acquiring a new lock. Additionally, `SetTriggerStatus` removes TTL on terminal statuses (`COMPLETED`/`FAILED_FINAL`) so trigger records persist indefinitely.

## [0.5.2] - 2026-03-05

### Fixed

- **Hourly SLA deadline offset**: relative deadline `:MM` for hourly pipelines (date format `2026-03-05T12`) now resolves to H+1:MM instead of H:MM. Data for hour H isn't generated until ~H+1:00, so the previous calculation set the breach deadline before data existed — guaranteeing a false breach every execution. Daily pipelines are unchanged.

## [0.5.1] - 2026-03-05

### Added

- **Proactive SLA monitoring**: watchdog Lambda creates EventBridge Scheduler entries for all pipelines with SLA configs, ensuring warnings and breaches fire even when pipelines never trigger (data never arrives, sensor fails, trigger missed). Idempotent via deterministic scheduler names — `ConflictException` means the schedule already exists and is skipped. (#45)

### Changed

- **SLA scheduling moved from SFN to watchdog**: removed `CheckSLAConfig` and `ScheduleSLAAlerts` states from the Step Function (18 → 16 states). The SFN retains only `CancelSLASchedules` to clean up unfired timers on job completion. (#45)
- **CancelSLASchedules accepts deadline/expectedDuration**: instead of pre-computed `warningAt`/`breachAt`, the cancel handler now receives raw SLA config and recalculates internally. This decouples cancel from the removed scheduling state. (#45)
- Watchdog Lambda now requires `SLA_MONITOR_ARN`, `SCHEDULER_ROLE_ARN`, and `SCHEDULER_GROUP_NAME` environment variables and `scheduler:CreateSchedule` + `iam:PassRole` IAM permissions. (#45)

## [0.5.0] - 2026-03-04

### Added

- **Centralized observability pipeline**: new `event-sink` Lambda writes all 14 EventBridge event types to a DynamoDB events table with a GSI for querying by event type and timestamp. New `alert-dispatcher` Lambda reads from an SQS alert queue and delivers formatted Slack notifications. EventBridge rules route events to both targets automatically. (#41)
- **Slack Bot API with message threading**: alert-dispatcher uses `chat.postMessage` with Bot token authentication. Thread records (`THREAD#{scheduleId}#{date}`) stored in the events table group related alerts into Slack threads by pipeline, schedule, and date. First alert for a pipeline-day creates a new thread; subsequent alerts reply in-thread. (#41)
- **SLA warning suppression**: `fire-alert` mode checks `BreachAt` timestamp before publishing `SLA_WARNING`. If breach time has already passed, the warning is suppressed to prevent duplicate warning+breach notifications. `handleSLASchedule` now includes `BreachAt` in warning payloads. `handleSLAReconcile` fires breach only (not both warning and breach) when past breach time. (#41)
- **Manual rerun system**: external processes write `RERUN_REQUEST#` records to the control table. Stream-router validates requests with a circuit breaker that compares sensor `updatedAt` vs joblog `completedAt` — rejects reruns when no new data has arrived. (#40)
- **Late data arrival detection**: stream-router detects sensor updates after job completion and publishes `LATE_DATA_ARRIVAL` events to EventBridge. (#40)
- **Prefix-match sensor keys**: stream-router matches sensor keys by prefix for per-period pipelines, enabling a single trigger condition to match sensors keyed with date+hour suffixes. (#38)
- **Watchdog trigger reconciliation**: watchdog re-evaluates sensor trigger conditions every 5 minutes. If a sensor meets the trigger threshold but no trigger lock exists (due to a silent completion-write failure), the watchdog acquires the lock, starts the Step Function, and publishes a `TRIGGER_RECOVERED` event. (#44)
- New event types: `LATE_DATA_ARRIVAL`, `RERUN_REJECTED`, `RETRY_EXHAUSTED`, `TRIGGER_RECOVERED`
- New DynamoDB events table with GSI1 (`eventType` → `timestamp`) for centralized event logging
- SQS alert queue with dead-letter queue for reliable Slack delivery

### Changed

- alert-dispatcher now requires `SLACK_BOT_TOKEN` and `SLACK_CHANNEL_ID` environment variables (replaces `SLACK_WEBHOOK_URL`)
- Terraform module exposes `slack_bot_token` (sensitive) and `slack_channel_id` variables instead of `slack_webhook_url`
- Lambda function count: 4 → 6 (added event-sink and alert-dispatcher)

### Fixed

- Orchestrator remaps per-period sensor keys during evaluation, preventing key mismatch when sensors use date+hour suffixes (#39)
- `ValidationExhausted` now ends the Step Functions execution as `FAILED` instead of `SUCCEEDED` (#41)
- Joblog entry written on validation exhaustion for audit trail completeness (#41)
- Watchdog prefix-matches trigger records for per-hour pipelines instead of requiring exact key match (#41)
- SLA deadline calculation for daily pipelines with next-day deadlines (e.g., `"02:00"`) now rolls forward 24 hours when the computed breach time is already past (#43)

## [0.4.0] - 2026-03-03

### Added

- **SLA monitoring via EventBridge Scheduler**: one-time Scheduler entries fire `SLA_WARNING` and `SLA_BREACH` events at exact timestamps, replacing the previous parallel-branch polling approach. Schedules auto-delete after firing. On job completion, unfired schedules are cancelled and `SLA_MET` is published.
- **Sub-daily execution granularity**: pipelines can run at hourly or daily cadence depending on sensor data. When sensors include both `date` and `hour` fields, the framework uses a composite execution date (`2026-03-03T10`). Glue triggers receive `--par_day` and `--par_hour` arguments automatically.
- **Infrastructure trigger retry**: trigger execution failures (e.g., Glue `ConcurrentRunsExceededException`) retry 4 times with exponential backoff (30s, 60s, 120s, 240s) via Step Functions native Retry. Each failure is logged to the joblog table for audit. This retry budget is separate from `maxRetries` for job failures.
- **StatusChecker fallback in check-job**: when no terminal joblog entry exists, the orchestrator polls the trigger API directly to determine job status.

### Changed

- **Declarative validation rules** replace the archetype/trait/evaluator system. Pipeline configs define validation as YAML rules (`exists`, `equals`, `gt`, `gte`, `lt`, `lte`, `age_lt`, `age_gt`) — no custom evaluator code needed.
- **3 DynamoDB tables** (control, joblog, rerun) replace the single-table design for clearer access patterns and independent scaling.
- **4 Lambda functions** (stream-router, orchestrator, sla-monitor, watchdog) replace the previous 7+ handlers. The orchestrator is a multi-mode handler covering evaluate, trigger, check-job, and post-run.
- **18-state sequential Step Functions workflow** replaces the 47-state machine. SLA monitoring uses EventBridge Scheduler instead of a parallel branch.
- **EventBridge events** replace SNS for all alerting and lifecycle notifications.
- **Reusable Terraform module** — consumers deploy infrastructure without framework code in their repo.
- **Framework reads DynamoDB only** — external processes push sensor data into the control table.
- **sla-monitor Lambda** supports 5 modes: `schedule`, `cancel`, `fire-alert`, `calculate`, `reconcile`.
- **Trigger state** retries infrastructure failures independently of job failure retries (`maxRetries`). Exhausted trigger retries route to SLA cleanup and graceful termination instead of crashing.

### Removed

- Redis and Postgres storage providers (AWS-first; GCP and Azure planned after AWS stabilizes)
- CLI binary (`cmd/interlock`) and HTTP server
- Archetype, trait, and evaluator subprocess system
- Local mode (Docker Compose + Redis)
- Cascade notifications, post-completion drift monitoring, replay support
- SNS alert sinks, S3 alert sinks
- cobra, chi, pgx, go-redis, color dependencies

### Fixed

- Pipeline config included in Step Functions execution input, eliminating redundant DynamoDB reads during orchestrator modes (#30)
- YAML configs converted to JSON before DynamoDB storage (#27)
- Missing trigger enable variables added to Terraform module (`enable_emr_serverless_trigger`, `enable_sfn_trigger`) (#26)
- Sensor data `data` map unwrapped in stream-router before trigger condition evaluation (#28)
- Orchestrator output uses `status` string instead of `passed` boolean (#29)
- SLA monitor handles relative `:MM` deadline format for hourly pipelines (#35)
- `check-job` skips non-terminal joblog events (e.g., `infra-trigger-failure`) to prevent infinite polling loops (#36)

## [0.3.1] - 2026-02-28

### Fixed

- **stream-router date accuracy**: MARKER record processing now reads the `date` field from the DynamoDB NewImage when present, falling back to `time.Now().UTC()` for backward compatibility. This ensures correct date resolution at midnight rollover — e.g., an h23 completion marker written at 00:01 carries the previous day's date rather than inheriting today from the wall clock.

## [0.3.0] - 2026-02-27

### Added

- **Post-Completion Monitoring Expiry**: watchdog handles `COMPLETED_MONITORING → COMPLETED` transitions
  - `CheckCompletedMonitoring()` pure function scans for runs in `COMPLETED_MONITORING` whose monitoring window has elapsed
  - Uses `RunLogEntry.UpdatedAt` as the monitoring start time — no schema changes required
  - Transitions expired runs to `COMPLETED` via `PutRunLog`, appends `EventMonitoringCompleted` audit event
  - Monitoring window duration read from `Watch.Monitoring.Duration` per-pipeline config
  - Wired into both local-mode `Watchdog.scan()` and Lambda handler
  - Offloads the monitoring wait from Step Function executions to the watchdog's 5-minute scan, freeing SFN capacity immediately after the Glue job succeeds
  - `MonitoringResult` exported type for callers to inspect results
  - 3 unit tests: expired → transitions, still-in-window → skips, already-completed → ignores

## [0.2.1] - 2026-02-26

### Fixed

- **Evaluation retry loop**: Step Function now retries trait evaluation every 60s when traits aren't ready, terminating via the existing validation timeout. Previously in AWS event-driven mode, the SFN wrote a PENDING RUNLOG and exited immediately — the RUNLOG stayed PENDING indefinitely unless a new MARKER arrived. The local watcher loop was unaffected.
- **ResolvePipeline error logging**: Step Function now writes a FAILED RUNLOG when `ResolvePipeline` returns an error (missing archetype, pipeline not found, archetype resolution failure). Previously these configuration errors caused a silent exit with no audit trail.
- **`logResult` attempt counter**: `attemptNumber` now only increments when retrying after a terminal state (COMPLETED/FAILED/CANCELLED). Transitioning within the same attempt (e.g., PENDING → COMPLETED) preserves the counter.
- **Validation timeout test**: Fixed midnight boundary edge case in `TestCheckValidationTimeout_NotBreached` where `now + 1h` wrapping past midnight caused a false positive.

### Changed

- Step Function state count: 49 → 52 (added `LogResolveFailed`, `CheckIfFirstEvalAttempt`, `WaitForReadiness`)

## [0.2.0] - 2026-02-25

### Added

- **Lifecycle Events**: stream-router publishes SNS events on pipeline terminal status changes
  - `PIPELINE_COMPLETED` and `PIPELINE_FAILED` events emitted to a dedicated lifecycle SNS topic
  - Configurable via `LIFECYCLE_TOPIC_ARN` environment variable on stream-router Lambda
  - Best-effort publishing — errors are logged, not propagated
  - `LifecycleEventsPublished` expvar counter for observability
  - `LifecycleEvent` struct in `internal/lambda/types.go`
- **Stuck-Run Detection**: watchdog detects runs stuck in non-terminal states
  - `CheckStuckRuns()` pure function scans for runs in PENDING/TRIGGERING/RUNNING beyond a configurable threshold
  - Default threshold: 30 minutes, configurable via `WatchdogConfig.StuckRunThreshold`
  - Dedup via distributed lock (`watchdog:stuck:{pipeline}:{schedule}:{date}`, 24h TTL)
  - `EventRunStuck` event kind for audit trail
  - `RUN_STUCK` alert with Category `"stuck_run"`
  - `StuckRunsDetected` expvar counter
  - 265 new lines of tests in `watchdog_test.go`
- **Alert Categorization**: machine-readable `Category` field on all alerts
  - `Alert.Category` field (JSON: `alertType`) set by all alert producers
  - Values: `schedule_missed`, `stuck_run`, `evaluation_sla_breach`, `completion_sla_breach`, `validation_timeout`, `trait_drift`
  - Enables downstream consumers (alert-logger, dashboards) to filter and route by category without parsing message strings
- New `EventKind` values: `PIPELINE_COMPLETED`, `PIPELINE_FAILED`, `RUN_STUCK`

## [0.1.1] - 2026-02-25

### Added

- **SLA Watchdog**: Framework-level absence detection for silently missed pipelines
  - `internal/watchdog/` package with `CheckMissedSchedules()` pure function and `Watchdog` polling struct
  - Detects when upstream ingestion fails silently and no evaluation starts by the configured deadline
  - Deadline resolution: schedule-level `Deadline` > `SLA.EvaluationDeadline`
  - Dedup via distributed lock (`watchdog:{pipeline}:{schedule}:{date}`, 24h TTL)
  - Respects calendar exclusions and per-pipeline watch enable/disable
  - `EventScheduleMissed` event kind for audit trail
  - `WatchdogConfig` with enable/interval on `ProjectConfig`
  - `SchedulesMissed` expvar counter
  - 11 unit tests covering all edge cases
- AWS Lambda handler for watchdog (`cmd/lambda/watchdog/`), invoked by EventBridge
- Terraform resources: watchdog Lambda, EventBridge rule, IAM role (DynamoDB RW + SNS publish)

## [0.1.0] - 2026-02-23

Initial release of the Interlock STAMP-based safety framework for data pipeline reliability.

### Added

#### Core Framework
- STAMP safety model with archetypes, traits, readiness rules, and run state machine
- Engine for trait evaluation and readiness checking (`internal/engine/`)
- Subprocess and HTTP evaluator runners with JSON protocol (`internal/evaluator/`)
- Reactive watcher loop with poll-based evaluation lifecycle (`internal/watcher/`)
- Structured logging, request ID middleware, and HTTP API server

#### Storage Providers
- Redis provider with Lua CAS, Streams, TTL retention (`internal/provider/redis/`)
- DynamoDB provider with single-table design, conditional writes, GSI (`internal/provider/dynamodb/`)
- Postgres archival store with cursor-based incremental sync (`internal/provider/postgres/`)
- Shared provider conformance test suite — 15 contract tests both backends pass

#### Multi-Schedule and Calendar Exclusions
- Per-pipeline multi-schedule support with independent locks, run logs, and SLA windows
- Calendar-based exclusions (named YAML calendars + inline days/dates)
- Timezone-aware schedule activation and deadline resolution

#### Trigger Types
- 8 trigger types: HTTP, command, Airflow, Glue, EMR, EMR Serverless, Step Functions, Databricks
- Runner dispatch with injectable AWS SDK clients and lazy initialization
- Generic `CheckStatus` polling for all AWS and Databricks trigger types

#### Lifecycle Management
- Retry with configurable exponential backoff and failure classification
- Cascade notifications to downstream pipelines
- Post-completion drift monitoring with configurable duration
- Replay support for re-running completed pipelines
- SLA tracking with evaluation and completion deadlines

#### AWS Event-Driven Architecture
- 5 Lambda handlers: stream-router, evaluator, orchestrator, trigger, run-checker
- Step Function state machine (47 states) orchestrating full pipeline lifecycle
- DynamoDB Streams integration for event-driven evaluation
- SNS and S3 alert sinks for serverless alerting
- Shared Lambda init with environment-based configuration

#### Deployment
- Terraform modules for AWS deployment (DynamoDB, Lambda, Step Functions, SNS, IAM, EventBridge)
- S3 backend bootstrap for Terraform state
- Docker Compose local environment with Redis and Postgres
- Lambda build script for cross-compilation

#### Documentation
- Hugo documentation site with Hextra theme (18 content pages)
- GitHub Pages deployment workflow
- Architecture, configuration, deployment, and API reference docs

#### CI/CD
- Go CI workflow (lint, format, test)
- PR labeler for automatic path-based labels
- GitHub Pages docs deployment on push to main

#### Testing
- Unit tests for evaluator, orchestrator, run-checker, archiver, Lambda init, commands, schedule
- Local E2E test suite (6 scenarios with sensor-backed evaluators)
- AWS E2E test suite (6 scenarios with DynamoDB and Step Functions)

### License

Released under the [Elastic License 2.0](LICENSE).

[0.12.1]: https://github.com/dwsmith1983/interlock/releases/tag/v0.12.1
[0.12.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.12.0
[0.11.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.11.0
[0.10.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.10.0
[0.9.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.9.0
[0.8.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.8.0
[0.7.4]: https://github.com/dwsmith1983/interlock/releases/tag/v0.7.4
[0.7.3]: https://github.com/dwsmith1983/interlock/releases/tag/v0.7.3
[0.7.2]: https://github.com/dwsmith1983/interlock/releases/tag/v0.7.2
[0.7.1]: https://github.com/dwsmith1983/interlock/releases/tag/v0.7.1
[0.7.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.7.0
[0.6.2]: https://github.com/dwsmith1983/interlock/releases/tag/v0.6.2
[0.6.1]: https://github.com/dwsmith1983/interlock/releases/tag/v0.6.1
[0.6.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.6.0
[0.5.2]: https://github.com/dwsmith1983/interlock/releases/tag/v0.5.2
[0.5.1]: https://github.com/dwsmith1983/interlock/releases/tag/v0.5.1
[0.5.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.5.0
[0.4.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.4.0
[0.3.1]: https://github.com/dwsmith1983/interlock/releases/tag/v0.3.1
[0.3.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.3.0
[0.2.1]: https://github.com/dwsmith1983/interlock/releases/tag/v0.2.1
[0.2.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.2.0
[0.1.1]: https://github.com/dwsmith1983/interlock/releases/tag/v0.1.1
[0.1.0]: https://github.com/dwsmith1983/interlock/releases/tag/v0.1.0
