---
title: Terraform
weight: 1
description: Deploy Interlock as a reusable Terraform module on AWS.
---

Interlock ships as a reusable Terraform module in `deploy/terraform/`. The module creates all required AWS infrastructure: DynamoDB tables, Lambda functions, Step Functions, EventBridge, and IAM roles. Your project consumes the module and provides pipeline YAML files -- no framework code runs in your repository.

## Prerequisites

- Terraform >= 1.5
- AWS CLI v2 configured with appropriate credentials
- AWS provider >= 5.0
- Go 1.26+ (to build Lambda binaries)
- `zip` (used by `deploy/build.sh` to package each handler)

## Quick Start

### 1. Build Lambda Binaries

From a clone of the repository, checked out at the release you want to run:

```bash
git checkout <release-tag>
./deploy/build.sh
```

This cross-compiles the 6 Lambda handlers (`stream-router`, `orchestrator`, `sla-monitor`, `watchdog`, `event-sink`, `alert-dispatcher`) for `linux/arm64` and outputs them to `deploy/dist/`.

### 2. Write Pipeline Configs

Create YAML files in a `pipelines/` directory. Each file defines one pipeline and is named after its pipeline ID (`gold-revenue.yaml` for `pipeline.id: gold-revenue`); `terraform plan` fails when the two differ:

```yaml
# pipelines/gold-revenue.yaml
pipeline:
  id: gold-revenue
  owner: analytics-team
  description: Gold-tier revenue aggregation pipeline

schedule:
  cron: "0 8 * * *"
  timezone: UTC
  trigger:                 # the sensor's data.date sets the run date
    key: upstream-complete
    check: equals
    field: status
    value: ready
    cutoff: "12:00"
    cutoffDayOffset: 1
  evaluation:
    window: 1h
    interval: 5m

sla:
  deadline: "10:00"
  deadlineDayOffset: 1
  expectedDuration: 30m

validation:
  trigger: "ALL"
  rules:
    - key: upstream-complete
      check: equals
      field: status
      value: ready
    - key: row-count
      check: gte
      field: count
      value: 1000

job:
  type: glue
  config:
    jobName: gold-revenue-etl
  maxRetries: 2
  jobPollWindowSeconds: 3600
```

See [Pipeline Configuration](../../configuration/pipelines/) for the full YAML schema, including per-source rerun limits and failure classification.

### 3. Write the Mapping File

Give every pipeline a criticality level in a mapping file next to the `pipelines/` directory. Without an entry for `gold-revenue`, `terraform plan` fails with `pipeline gold-revenue has no criticality level; add it to the mapping file`:

```yaml
# mapping.yaml
pipelines:
  gold-revenue: { criticality: high }
```

The level decides which SNS topics page for the pipeline's problems and how often an open problem reminds. See [Mapping File](../../configuration/mapping/) for calendars, levels and the checks the plan runs.

### 4. Use the Module

Reference the Interlock module from your Terraform configuration, using the clone you built from so the module and the binaries match. The module declares no provider, so configure the AWS provider yourself:

```hcl
provider "aws" {
  region = "us-east-1"
}

module "interlock" {
  source = "path/to/interlock/deploy/terraform"

  environment    = "production"
  dist_path      = "path/to/interlock/deploy/dist"
  pipelines_path = "${path.module}/pipelines"
  mapping_file   = "${path.module}/mapping.yaml"

  # gold-revenue is a glue job
  enable_glue_trigger = true
  glue_job_arns       = ["arn:aws:glue:us-east-1:123456789012:job/gold-revenue-etl"]

  tags = {
    Project     = "interlock"
    Environment = "production"
  }
}
```

Each AWS job type a pipeline uses needs its `enable_*_trigger` flag and its ARN list (see the table below); without them the orchestrator is not allowed to start the job.

### 5. Deploy

```bash
terraform init
terraform plan
terraform apply
```

## Module Variables

| Variable | Type | Default | Description |
|---|---|---|---|
| `environment` | string | -- | Environment name (e.g., `staging`, `production`). Prefixes all resource names. |
| `dist_path` | string | -- | Path to the directory containing Lambda zip files |
| `pipelines_path` | string | -- | Path to directory containing pipeline YAML configuration files |
| `mapping_file` | string | `""` | Path to the [mapping file](../../configuration/mapping/) (YAML): shared skip calendars, each pipeline's criticality level and the reminder interval per level, checked at plan time and written as the mapping row. Every pipeline needs a level, so only a deployment without pipeline files can leave it empty; empty writes no row |
| `tags` | map(string) | `{}` | Tags to apply to all resources |
| `lambda_memory_size` | number | `128` | Memory (MB) for stream-router, orchestrator, sla-monitor and watchdog; event-sink and alert-dispatcher stay at 128 |
| `log_retention_days` | number | `30` | CloudWatch log retention in days |
| `watchdog_schedule` | string | `rate(5 minutes)` | EventBridge schedule expression for the watchdog Lambda. SLA alerts go out on the first pass at or after their time, so the interval is how late one can be. Keep it well under 24 hours: a breach not sent within 24 hours of its time is never sent (see [Deadline Evaluation](../../configuration/schedules/#deadline-evaluation)). The value is checked against `watchdog_heartbeat_minutes` and, for a `rate()` schedule, against the shortest reminder interval of a level some pipeline uses (see [Checks](../../configuration/mapping/#checks)) |
| `watchdog_heartbeat_minutes` | number | `15` | Minutes without a watchdog invocation before the `{env}-interlock-watchdog-heartbeat` alarm fires; a multiple of 5 from 10 to 1440. With a `rate()` schedule the plan fails unless it is at least twice the interval. A `cron()` schedule is not checked: set it above the longest gap between cron runs |
| `sfn_timeout_seconds` | number | `14400` | Step Functions global execution timeout in seconds (default 4h). A pipeline whose `schedule.evaluation.window` plus `job.jobPollWindowSeconds` plus the longest [retry delay](../../configuration/pipelines/#retry-budgets) it can reach (by the larger of `maxRetries` and `maxCodeRetries`, default 1: 1, 2, 4 or 8 minutes for 1 to 4 retries, 15 minutes from 5 up, nothing when both are 0) exceeds it is rejected as `CONFIG_INVALID`. The sum is a floor: evaluations, status polls, launch retries and throttle retries also take time, so leave headroom. Lowering it can reject existing pipelines on the next config refresh |
| `trigger_max_attempts` | number | `3` | Retries the Trigger state makes after its first attempt when a job cannot be started (waits start at 30s and double: 30s, 60s, 120s at the default) |
| `enable_glue_trigger` | bool | `false` | Grant orchestrator Lambda permission to start Glue jobs |
| `glue_job_arns` | list(string) | `[]` | Glue job ARNs the orchestrator may start and poll. Required, non-empty, when `enable_glue_trigger` is `true` |
| `enable_emr_trigger` | bool | `false` | Grant orchestrator Lambda permission to submit EMR steps |
| `emr_cluster_arns` | list(string) | `[]` | EMR cluster ARNs the orchestrator may submit steps to and poll. Required, non-empty, when `enable_emr_trigger` is `true` |
| `enable_emr_serverless_trigger` | bool | `false` | Grant orchestrator Lambda permission to start EMR Serverless jobs |
| `emr_serverless_app_arns` | list(string) | `[]` | EMR Serverless application ARNs the orchestrator may start job runs on and poll. Required, non-empty, when `enable_emr_serverless_trigger` is `true` |
| `emr_serverless_execution_role_arns` | list(string) | `[]` | IAM role ARNs EMR Serverless job runs execute under; the orchestrator gets `iam:PassRole` on them, only for `emr-serverless.amazonaws.com`. Required, non-empty, when `enable_emr_serverless_trigger` is `true` |
| `enable_sfn_trigger` | bool | `false` | Grant orchestrator Lambda permission to start Step Functions executions |
| `sfn_trigger_arns` | list(string) | `[]` | State machine ARNs the orchestrator may start and poll; alias and version ARNs are accepted, execution ARNs are not. Required, non-empty, when `enable_sfn_trigger` is `true` |
| `enable_lambda_trigger` | bool | `false` | Grant orchestrator Lambda permission to invoke Lambda functions |
| `lambda_trigger_arns` | list(string) | `[]` | Lambda function ARNs the orchestrator may invoke (scoped IAM). Required, non-empty, when `enable_lambda_trigger` is `true` |
| `slack_bot_token` | string (sensitive) | `""` | Deprecated: every plan warns when it is set without `slack_secret_arn`; use `slack_secret_arn`. Slack Bot API token with `chat:write` scope for alert-dispatcher |
| `slack_channel_id` | string | `""` | Slack channel ID for alert notifications (required when `slack_bot_token` or `slack_secret_arn` is set; all three empty = logging only) |
| `slack_secret_arn` | string | `""` | AWS Secrets Manager ARN containing the Slack bot token. When set, alert-dispatcher reads the token from Secrets Manager instead of the `slack_bot_token` environment variable |
| `trigger_secrets_arn` | string | `""` | Full Secrets Manager secret ARN, including its random 6-character suffix, in the deployment's region (no wildcards), holding a JSON object of `INTERLOCK_` variables for trigger auth. The orchestrator loads it at cold start and is granted `secretsmanager:GetSecretValue` on it; see [Setting `INTERLOCK_` values](../../configuration/triggers/#setting-interlock_-values) |
| `orchestrator_env` | map(string) | `{}` | Extra orchestrator environment variables; every key must match `^INTERLOCK_[A-Z0-9_]+$` and may not be `INTERLOCK_PIPELINE_ID`, `INTERLOCK_SCHEDULE_ID`, `INTERLOCK_DATE` or `INTERLOCK_RUN_ID`, which each run sets itself. Values are stored in Terraform state and shown in plans and the Lambda console, so put tokens in `trigger_secrets_arn` |
| `events_table_ttl_days` | number | `90` | TTL in days for events table records; must be at least 1 |
| `deletion_protection` | bool | `true` | Deletion protection on all four DynamoDB tables. `terraform destroy` cannot remove a protected table: set it to `false` and apply first (see [Tear Down](#tear-down)) |
| `lambda_concurrency` | object | See below | Reserved concurrent executions per Lambda function |
| `alert_sns_topic_arns` | map(list(string)) | `{}` | SNS topic ARNs by level (`critical`, `high`, `low`, `non-critical`), at most 5 per level and no topic twice in one level, all in the deployment's region. Problem events of a level go to its topics, and CloudWatch alarms go to the `critical` ones on `ALARM`, one notification per component; see [Paging by Criticality](../../reference/alerting/#paging-by-criticality) and [SNS Topics](#sns-topics). Replaces `sns_alarm_topic_arn` |
| `kms_key` | object({ arn = string }) | `null` | Customer managed KMS key for the DynamoDB tables and SQS queues, as `{ arn = <key ARN> }`. A key created in the same apply works. Null = AWS managed keys for the tables, the stream-router DLQs, the event-sink DLQ and the SLA schedule DLQ, SQS-managed encryption for the alert queues and the event-sink delivery DLQ. When set, the key policy must let EventBridge use the key; see [Encryption](#encryption) |

#### Lambda Concurrency Defaults

The `lambda_concurrency` variable is an object with per-function keys:

```hcl
lambda_concurrency = {
  stream_router    = 10
  orchestrator     = 10
  sla_monitor      = 5
  watchdog         = 2
  event_sink       = 5
  alert_dispatcher = 3
}
```

Set any key to `-1` to use unreserved concurrency (Lambda default).

A synchronous `lambda` job holds one orchestrator instance until its function returns, up to about 100 seconds. Set `orchestrator` above the number of `lambda` jobs that can run at once across all pipelines: while every instance is taken, the state machine's other calls are throttled, and each retries [for three minutes](../../guides/retry-loop-asl/#error-handling) before its step fails, with delays that are not randomised, so calls throttled at the same moment retry together.

## Encryption

With `kms_key` null, the tables use the AWS managed DynamoDB key, the stream-router DLQs, the event-sink DLQ and the SLA schedule DLQ the AWS managed SQS key, and the alert queues and the event-sink delivery DLQ SQS-managed encryption (SSE-SQS). These three cannot use the AWS managed SQS key (`alias/aws/sqs`): EventBridge delivers to them as `events.amazonaws.com`, and that key's policy cannot be changed to allow it.

Pass the key's ARN in an object. A key created in the same configuration works on the first apply, since the module checks whether `kms_key` is set rather than reading the ARN, which is not known until the key exists:

```hcl
resource "aws_kms_key" "interlock" {
  enable_key_rotation = true
  # policy = ... (with the EventBridge statement below)
}

module "interlock" {
  source = "path/to/interlock/deploy/terraform"

  kms_key = { arn = aws_kms_key.interlock.arn }
  # ...
}
```

The ARN must be a key ARN: an alias ARN, key ID or wildcard fails validation, at plan, or at apply when the ARN is only known then.

When you set `kms_key`, every table and queue uses your key, and its key policy must let EventBridge use it, or alerts never reach the alert queue and events the event-sink did not get never reach its delivery DLQ. One statement covers both. The condition limits the grant to EventBridge rules in the account the module is deployed in, so `<account-id>` is that account, which need not be the one that owns the key; the alert queue's policy already accepts messages only from the module's two alert rules:

```json
{
  "Sid": "Allow EventBridge to use the key",
  "Effect": "Allow",
  "Principal": { "Service": "events.amazonaws.com" },
  "Action": ["kms:Decrypt", "kms:GenerateDataKey"],
  "Resource": "*",
  "Condition": {
    "StringEquals": { "aws:SourceAccount": "<account-id>" }
  }
}
```

If the key policy does not let EventBridge use the key, the deploy still succeeds and alerts are dropped: the `FailedInvocations` metric of the alert rules rises, their `{env}-interlock-rule-*-failed-invocations` alarms fire and raise the `{env}-interlock-component-alerting` composite alarm, and CloudTrail shows a KMS `AccessDenied` for `events.amazonaws.com`. The composite's own Slack message is dropped too, because it travels the `cw_alarm_alert` rule to the same queue. It still reaches the events table, since the alarm log rule targets the event-sink Lambda, and it reaches people through the `critical` topics of `alert_sns_topic_arns`, so set one. When the alarm fires, check this statement and its `aws:SourceAccount` condition. Without it, an event EventBridge could not hand to the event-sink is dropped as well, instead of reaching the [delivery DLQ](#undelivered-events).

The module grants every Lambda role `kms:Decrypt` and `kms:GenerateDataKey` on the key. All six read or write the encrypted tables. The stream-router also reads the table streams and sends to its DLQs, the event-sink sends to its DLQ, the sla-monitor sends to the SLA schedule DLQ, and the alert-dispatcher receives from the alert queue. The Scheduler execution role `{env}-interlock-scheduler-sla` gets the same two actions, through SQS only (`kms:ViaService`), because Scheduler sends to the SLA schedule DLQ as that role. With a key in the same account, its key policy must let IAM policies grant it (the default key policy does, through the account root statement) or name these seven roles. With a key in another account, the key policy must also allow this account or those roles, and the role grants are still needed. Use a key dedicated to this deployment: the Lambda roles can decrypt anything else the key protects.

## Secrets Manager

Store the Slack bot token in AWS Secrets Manager and pass the ARN with the channel ID. The older `slack_bot_token` variable puts the token in the `SLACK_BOT_TOKEN` environment variable and Terraform state; it still works, but every plan warns about it:

```hcl
module "interlock" {
  source = "path/to/interlock/deploy/terraform"

  slack_secret_arn = "arn:aws:secretsmanager:us-east-1:123456789012:secret:interlock/slack-token-AbCdEf"
  slack_channel_id = "C0123456789"
  # ...
}
```

When `slack_secret_arn` is set, the module automatically grants `secretsmanager:GetSecretValue` to the alert-dispatcher Lambda role. Store a bot token (`xoxb-`) or a rotating token (`xoxe-`); the alert-dispatcher logs a warning for any other prefix. With `slack_bot_token`, `slack_secret_arn` and `slack_channel_id` all empty, alerts are only logged.

## CloudWatch Alarms

The module creates CloudWatch metric alarms across six categories, and four composite alarms that group them by component. Notifications go to the `critical` topics of `alert_sns_topic_arns` on `ALARM`, and to no topic on `OK`.

| Category | Alarms | Threshold |
|---|---|---|
| Lambda errors | One per function (6 total) | `Errors >= 1` per 5-minute period |
| Step Functions failures | One for the pipeline state machine | `ExecutionsFailed >= 1` per 5-minute period |
| DLQ depth | One per dead-letter queue (6 total) | `ApproximateNumberOfMessagesVisible >= 1` |
| Stream iterator age | One for the stream-router function (covers both the control and joblog streams) | `IteratorAge >= 300,000ms` (5 minutes) |
| Alert rule delivery | One per rule that sends alerts to the alert queue (`alert_events`, `alert_bad_run_row`, `cw_alarm_alert`) or to the SNS topics of a level (`sns_<level>`) | `FailedInvocations >= 1` per 5-minute period |
| Watchdog heartbeat | One for the watchdog function | `Invocations < 1` in every 5-minute period for `watchdog_heartbeat_minutes` (default 15); no data counts as breaching |

The heartbeat alarm fires when the watchdog stops running, for example when its schedule rule is disabled or stalls after an apply. Its `Errors` alarm cannot show that, since a function that is not invoked has no errors. It fires after about `watchdog_heartbeat_minutes` without an invocation, and up to about 10 minutes more because of how CloudWatch evaluates missing data. To check it on a deployed stack, disable the `{env}-interlock-watchdog` rule: the alarm goes to `ALARM`, and the Slack message of the `{env}-interlock-component-watchdog` composite arrives within that time.

A first deploy raises one heartbeat `ALARM` before the watchdog's first run, since the new function has no invocations yet. It clears on that run, within about `watchdog_heartbeat_minutes` (15 by default); the change to `OK` goes to the events table only. With `critical` topics set, that `ALARM` pages them and no `OK` notification follows. This is expected on a first deploy, not a fault. The page comes from the `{env}-interlock-component-watchdog` composite, which goes to `ALARM` with the heartbeat alarm.

### One Notification per Component

One fault often raises several alarms: a failing stream-router raises its `Errors` alarm and its iterator age alarm. The alarms that clear by themselves are grouped by component under a composite alarm, `{env}-interlock-component-<component>`, whose rule is `ALARM("<member>") OR ALARM("<member>") ...`. The members have no actions. The composite notifies the `critical` topics and Slack once, when the first member goes to `ALARM`, and its state reason names that member's ARN.

| Component | Composite alarm | Members |
|---|---|---|
| Stream | `{env}-interlock-component-stream` | `{env}-interlock-stream_router-errors`, `{env}-interlock-stream-router-iterator-age` |
| Execution | `{env}-interlock-component-execution` | `{env}-interlock-orchestrator-errors`, `{env}-interlock-sfn-failures` |
| Watchdog | `{env}-interlock-component-watchdog` | `{env}-interlock-watchdog-errors`, `{env}-interlock-watchdog-heartbeat` |
| Alerting | `{env}-interlock-component-alerting` | `{env}-interlock-alert_dispatcher-errors` and every `{env}-interlock-rule-<rule>-failed-invocations` alarm (`alert_events`, `alert_bad_run_row`, `cw_alarm_alert`, and `sns_<level>` for each level with topics) |

The other alarms notify alone, as before:

- the six `{env}-interlock-dlq-<queue>-depth` alarms, because a queue alarm stays in `ALARM` until someone drains the queue, and inside a composite it would hold the composite in `ALARM` and hide later faults of the same component
- `{env}-interlock-sla_monitor-errors` and `{env}-interlock-event_sink-errors`, whose functions have no second alarm to group with

CloudWatch acts only on a change of state. A second member going to `ALARM` while its composite is already in `ALARM` sends no new notification; check the members of a composite in `ALARM` before treating it as one fault. The member's change is still an `INFRA_ALARM` row in the events table. Each composite alarm costs about 0.50 USD a month, about 2 USD for the four.

CloudWatch alarm state changes are reshaped via EventBridge input transformers into `INFRA_ALARM` events. Every state change of every alarm, members and composites alike, is written to the events table. A change to `ALARM` of a composite or of an alarm that notifies alone is also sent to Slack. Infrastructure alerts appear alongside pipeline lifecycle events.

```hcl
module "interlock" {
  source = "path/to/interlock/deploy/terraform"

  alert_sns_topic_arns = {
    critical = [aws_sns_topic.ops_alerts.arn]
  }
  # ...
}
```

## SNS Topics

The topics in `alert_sns_topic_arns` are yours; the module only publishes to them. They must be in the deployment's region. The plan does not check the region, and a topic in another region fails at apply or on every publish. EventBridge publishes problem events and CloudWatch publishes alarm notifications, so each topic's policy needs a statement that lets both services publish (critical topics need both, other levels only EventBridge):

```json
{
  "Sid": "Allow Interlock to publish",
  "Effect": "Allow",
  "Principal": { "Service": ["events.amazonaws.com", "cloudwatch.amazonaws.com"] },
  "Action": "sns:Publish",
  "Resource": "<topic-arn>",
  "Condition": {
    "StringEquals": { "aws:SourceAccount": "<account-id>" }
  }
}
```

Without it the deploy succeeds and nothing is published: a level rule's `{env}-interlock-rule-sns_<level>-failed-invocations` alarm fires, and an alarm's own notification is dropped. EventBridge drops an event refused for missing permissions (the topic policy) at once, without retrying, and retries other failed publishes for up to 24 hours before dropping them. The rule's `FailedInvocations` alarm is the signal, along with the event's own Slack alert for every routed type except `WATCHDOG_DEGRADED`, which is not sent to Slack. A topic encrypted with a KMS key needs a customer managed key whose key policy lets both services use it (`kms:Decrypt` and `kms:GenerateDataKey`, the same statement as in [Encryption](#encryption) with `cloudwatch.amazonaws.com` added to the principals). The AWS managed SNS key (`alias/aws/sns`) cannot be used, because its policy cannot grant either service.

## What Gets Created

### DynamoDB Tables

The module creates 4 tables, all using on-demand billing:

| Table | Name Pattern | Purpose |
|---|---|---|
| Control | `{env}-interlock-control` | Pipeline configs, sensor data, locks, evaluation state (index `live`: `CONFIG` rows, `RUNNING` trigger rows and open problem rows) |
| Job Log | `{env}-interlock-joblog` | Job execution history and run status |
| Rerun | `{env}-interlock-rerun` | Rerun requests and tracking |
| Events | `{env}-interlock-events` | Centralized event log for dashboards and audit (GSI1: eventType → timestamp) |

All tables have TTL enabled on the `ttl` attribute, point-in-time recovery on, and deletion protection on unless `deletion_protection = false` (see [Tear Down](#tear-down)). The control and joblog tables have DynamoDB Streams enabled (`NEW_IMAGE`) to drive the stream-router Lambda.

### Lambda Functions

| Function | Name Pattern | Purpose |
|---|---|---|
| stream-router | `{env}-interlock-stream-router` | Processes DynamoDB stream events, starts Step Functions executions |
| orchestrator | `{env}-interlock-orchestrator` | Evaluates validation rules, triggers jobs, polls job status |
| sla-monitor | `{env}-interlock-sla-monitor` | Checks SLA deadlines, emits breach events |
| watchdog | `{env}-interlock-watchdog` | Checks for missed schedules and stale triggers |
| event-sink | `{env}-interlock-event-sink` | Captures all EventBridge events to the events table |
| alert-dispatcher | `{env}-interlock-alert-dispatcher` | Formats and delivers Slack notifications from the alert queue |

All Lambdas run on `provided.al2023` (custom runtime) with `arm64` architecture.

### Pipeline Config Loader

The module reads the `*.yaml` and `*.yml` files directly in `pipelines_path` (not subdirectories) and writes each as a CONFIG row in the control table: the config, converted to JSON, in the `config` attribute, with `live = CONFIG` so the Lambdas find it on the control table's `live` index (the config cache does not load a `CONFIG` row written without it, so its pipeline is not triggered or watched, and the stream-router reports the row as `CONFIG_INVALID`), keyed by `PIPELINE#<file name without extension>` / `CONFIG`. The file name must equal `pipeline.id`, or `terraform plan` fails. A team can instead write its own pipeline's `CONFIG` row from its own Terraform with `deploy/terraform/modules/pipeline`, marking the pipeline `team: true` in the mapping file (see [Shared Deployment](../../guides/shared-deployment/#from-the-teams-own-terraform)).

It also reads `mapping_file`, checks it against the pipeline files and writes it as the mapping row (`INTERLOCK#MAPPING` / `MAPPING`). Any problem fails the plan with one line per problem; see [Mapping File](../../configuration/mapping/#checks) for the checks.

This means pipeline configuration is managed entirely through Terraform -- update a YAML file, run `terraform apply`, and the new config is live.

### Step Functions

A single state machine (`{env}-interlock-pipeline`) orchestrates the full pipeline lifecycle:

1. **Evaluate** -- orchestrator Lambda evaluates validation rules
2. **Wait** -- if not ready, wait for the configured interval
3. **Re-evaluate** -- loop until ready or window expires
4. **Trigger** -- orchestrator starts the configured job
5. **Poll** -- orchestrator checks job status at intervals
6. **Complete** -- emit success/failure event to EventBridge

SLA monitoring uses EventBridge Scheduler — one-time schedule entries fire warning and breach alerts at exact timestamps, independent of the main evaluation loop.

The ASL definition is at `deploy/statemachine.asl.json` and uses `templatefile()` to substitute Lambda ARNs.

### EventBridge

| Resource | Name Pattern | Purpose |
|---|---|---|
| Custom event bus | `{env}-interlock-events` | All Interlock events (SLA breaches, completions, failures, missed schedules) |
| Watchdog schedule | `{env}-interlock-watchdog` | Invokes the watchdog Lambda on a recurring schedule (default bus) |
| All-events rule | `{env}-interlock-all-events` | Sends every Interlock event to the event-sink |
| Alert-events rule | `{env}-interlock-alert-events` | Sends alert events to the alert queue |
| Bad RUN# row alert rule | `{env}-interlock-alert-bad-run-row` | Sends the `WATCHDOG_DEGRADED` of an unreadable `RUN#` row (`kind: bad-run-row`) to the alert queue |
| SNS level rules | `{env}-interlock-sns-<level>` | Sends a level's problem events to its SNS topics (one rule per level with topics in `alert_sns_topic_arns`) |
| Alarm log rule | `{env}-interlock-cw-alarm-log` | Sends every alarm state change to the event-sink (default bus) |
| Alarm alert rule | `{env}-interlock-cw-alarm-alert` | Sends changes to `ALARM` of the component composites and the alarms that notify alone to the alert queue (default bus) |
| Alert queue | `{env}-interlock-alerts` | SQS queue the alert-dispatcher reads to post to Slack |
| Scheduler group | `{env}-interlock-sla` | EventBridge Scheduler group for the SLA warning and breach entries |

Four of the six functions (stream-router, orchestrator, sla-monitor, watchdog) publish events to the custom bus, and only their roles hold `events:PutEvents`, through their role policies; the bus has no resource policy. To let another account publish, add your own `aws_cloudwatch_event_bus_policy` on the bus (the `event_bus_name` output) that names specific accounts or roles, or uses the `aws:PrincipalOrgID` condition, and never `*`: anything allowed to put events can send events with `source: "interlock"` that the module's rules act on. The module already routes every event to the events table and, when `slack_secret_arn` and `slack_channel_id` are set, alert events to Slack. To reach SNS topics, set `alert_sns_topic_arns`: the `sns-<level>` rules send each problem event to the topics of its pipeline's level (see [SNS Topics](#sns-topics) and [Paging by Criticality](../../reference/alerting/#paging-by-criticality)). Add your own rules on the bus for other targets (SQS, Lambda, PagerDuty, etc.) or for event types the module does not route to SNS, such as `SLA_WARNING`. A rule of your own that sends a type the module already routes to the same SNS topic delivers it twice.

### IAM

Each Lambda gets its own execution role with least-privilege policies:

| Role | Permissions |
|---|---|
| stream-router | DynamoDB read/write (control, joblog, rerun), DynamoDB Streams (control + joblog), Step Functions `StartExecution`, EventBridge `PutEvents`, SQS `SendMessage` (DLQs) |
| orchestrator | DynamoDB read/write (control, joblog, rerun), Step Functions `StartExecution` (failure retries), EventBridge `PutEvents`, conditional trigger permissions |
| sla-monitor | DynamoDB read (control, joblog), `PutItem` and `UpdateItem` on control (problem rows, SLA verdict), EventBridge Scheduler create/delete/get with `iam:PassRole` on the Scheduler role, EventBridge `PutEvents`, SQS `SendMessage` (SLA schedule DLQ) |
| watchdog | DynamoDB read (control, joblog), DynamoDB write and delete (control only), Step Functions `StartExecution` (reconciliation), EventBridge Scheduler create (SLA schedules) with `iam:PassRole` on the Scheduler role, EventBridge `PutEvents` |
| event-sink | DynamoDB `PutItem` (events), SQS `SendMessage` (its DLQ) |
| alert-dispatcher | DynamoDB read/write (events, thread records), SQS `ReceiveMessage`, `DeleteMessage`, `GetQueueAttributes` and `ChangeMessageVisibility` (alert queue), conditional `secretsmanager:GetSecretValue` |

The Step Functions execution role has permission to invoke the orchestrator and sla-monitor Lambdas. The Scheduler execution role `{env}-interlock-scheduler-sla` may invoke the sla-monitor and send to the SLA schedule DLQ (`sqs:SendMessage`, plus `kms:Decrypt` and `kms:GenerateDataKey` on `kms_key` through SQS when set).

### Dead-Letter Queues

The module creates six SQS DLQs: two for failed DynamoDB stream processing, one for alerts that did not reach Slack, one for events the event-sink could not write, one for events EventBridge could not hand to the event-sink, and one for SLA alerts that were never published:

| Queue | Source |
|---|---|
| `{env}-interlock-sr-control-dlq` | Control table stream failures |
| `{env}-interlock-sr-joblog-dlq` | Job log table stream failures |
| `{env}-interlock-alert-dlq` | Alert queue messages the alert-dispatcher failed to deliver |
| `{env}-interlock-event-sink-dlq` | Events the event-sink failed to write |
| `{env}-interlock-event-sink-delivery-dlq` | Events EventBridge could not hand to the event-sink |
| `{env}-interlock-sla-schedule-dlq` | SLA warnings and breaches Scheduler could not deliver, or the sla-monitor failed on |

Stream event source mappings use `bisect_batch_on_function_error` with 3 retry attempts before routing to the DLQ. An alert is tried 10 times with growing waits (see [Delivery retries](../../reference/alerting/#alert-dispatcher-slack)).

#### Unwritten Events

EventBridge invokes the event-sink asynchronously. Lambda retries a failed event twice by default. An event that fails every try goes to `{env}-interlock-event-sink-dlq`, as does one that exceeds the maximum event age (6 hours by default). The queue keeps it for 14 days, and the `{env}-interlock-dlq-event_sink-depth` alarm fires when a message is in it. If Lambda cannot send to the queue, only the function's `DestinationDeliveryFailures` metric shows it. An event EventBridge could not hand to Lambda goes to a separate queue; see [Undelivered Events](#undelivered-events).

A message is Lambda's JSON record of the invocation. For an event that failed every try, `requestPayload` is the EventBridge event as the event-sink received it, `responsePayload` holds the error, and `requestContext.condition` is `RetriesExhausted`.

To write the event after fixing the cause, invoke the event-sink with the `requestPayload`:

```bash
queue_url=$(aws sqs get-queue-url --queue-name dev-interlock-event-sink-dlq \
  --query QueueUrl --output text)

aws sqs receive-message --queue-url "$queue_url" \
  --visibility-timeout 300 --wait-time-seconds 10 --output json > message.json
jq -r '.Messages[0].Body' message.json | jq '.requestPayload' > event.json

aws lambda invoke --function-name dev-interlock-event-sink \
  --cli-binary-format raw-in-base64-out --payload file://event.json response.json
```

This call waits for the result. The event is written when the output has no `FunctionError`; then delete the message. Otherwise `response.json` holds the error and the message is visible again after the 300 seconds.

```bash
aws sqs delete-message --queue-url "$queue_url" \
  --receipt-handle "$(jq -r '.Messages[0].ReceiptHandle' message.json)"
rm message.json event.json response.json
```

Replaying an event more than once is safe: its row's key comes from its content, so the same event rewrites the same row. Every event Interlock publishes carries a timestamp, alarm events included. An event without one is keyed on the time of the write, so replaying it adds a row.

#### Undelivered Events

The two rules that feed the event-sink, `{env}-interlock-all-events` and `{env}-interlock-cw-alarm-log`, send an event EventBridge could not hand to the function to `{env}-interlock-event-sink-delivery-dlq`. A retryable error, such as throttling, is retried for up to an hour first. An error retrying cannot fix, such as a missing invoke permission or a deleted function, sends the event to the queue at once. The rule's `FailedInvocations` metric counts the event when EventBridge gives up on it. The queue keeps the event for 14 days, and the `{env}-interlock-dlq-sink_delivery-depth` alarm fires when a message is in it. If EventBridge cannot send to the queue, the event is dropped and only the rule's `InvocationsFailedToBeSentToDlq` metric shows it.

Each message carries the attributes `RULE_ARN`, `TARGET_ARN`, `ERROR_CODE` and `ERROR_MESSAGE`. `EXHAUSTED_RETRY_CONDITION` and `RETRY_ATTEMPTS` appear when EventBridge retried the event; an error it does not retry, such as `NO_PERMISSIONS`, has neither. `RULE_ARN` tells the two rules apart.

To write the event after fixing the cause, receive the message as for [unwritten events](#unwritten-events), with `--message-attribute-names All` added, and save the event as `event.json`:

- From `all-events`: the body is the Interlock event. `jq -r '.Messages[0].Body' message.json > event.json`
- From `cw-alarm-log`: AWS does not document whether the body is the alarm event CloudWatch published or the `INFRA_ALARM` event the rule's input transformer builds from it, so inspect it first. A body with `"detail-type": "INFRA_ALARM"` is the event to invoke with. A raw alarm event (`"source": "aws.cloudwatch"`) must first be shaped like the transformer's output; `\u2014` is the dash in the transformer's message, so a replay builds the same row:

```bash
jq -r '.Messages[0].Body' message.json | jq '{
  source: "interlock",
  "detail-type": "INFRA_ALARM",
  detail: {
    pipelineId: "INFRASTRUCTURE",
    timestamp: .time,
    message: "\(.detail.alarmName): \(.detail.state.value) \u2014 \(.detail.state.reason)"
  }
}' > event.json
```

Then invoke the event-sink with `event.json` and delete the message once the output has no `FunctionError`, both as for unwritten events. A repeat writes the same row, since the key comes from the event's content. Never replay with `aws events put-events`: the alert rules would match the event again and send its alert a second time. Grant invoke rights on the event-sink with care: the function writes whatever event it is given, so the right to invoke it is write access to the events table.

When done, remove the local files: `rm message.json event.json response.json`.

#### Undelivered SLA Alerts

Each SLA warning and breach schedule names `{env}-interlock-sla-schedule-dlq` as its DLQ, with a maximum event age of one hour: an invoke Scheduler could not make goes to the queue within an hour. Scheduler invokes the sla-monitor asynchronously, so an error in the function itself is outside that limit. It arrives in the same queue through the function's on-failure destination, after Lambda's own asynchronous retries (two by default, with a maximum event age of 6 hours). The queue keeps messages for 14 days, and the `{env}-interlock-dlq-sla_schedule-depth` alarm fires when one is in it.

The queue holds two kinds of message:

- From Scheduler: message attributes `CONTAINS_INVALID_PAYLOAD`, `ERROR_CODE`, `ERROR_MESSAGE`, `EXECUTION_ID`, `IS_PAYLOAD_TRUNCATED`, `RETRY_ATTEMPTS`, `SCHEDULED_TIME`, `SCHEDULE_ARN` and `TARGET_ARN`, plus `EXHAUSTED_RETRY_CONDITION` when Scheduler retried the invoke (an error it does not retry, such as `AccessDeniedException`, has none and `RETRY_ATTEMPTS` is `0`). The body is the Lambda Invoke request, `{"FunctionName": "<sla-monitor ARN>", "InvocationType": "Event", "Payload": "<SLA input>"}`, with the SLA input as a JSON string. The SLA input carries `mode`, `pipelineId`, `scheduleId`, `date`, `alertType`, `deadline`, `timezone` and `breachAt`.
- From Lambda: the JSON record of the invocation, with the SLA input under `requestPayload`.

To publish the alert after fixing the cause, receive the message as for [unwritten events](#unwritten-events), with `--message-attribute-names All` added, and save the SLA input as `input.json`:

- From Scheduler: `jq -r '.Messages[0].Body' message.json | jq -r '.Payload' > input.json`
- From Lambda: `jq -r '.Messages[0].Body' message.json | jq '.requestPayload' > input.json`

Before invoking, check that its `mode` is `fire-alert` and that its `pipelineId` and `date` are ones you expect. Then invoke the sla-monitor with it, and delete the message once the output has no `FunctionError`:

```bash
aws lambda invoke --function-name dev-interlock-sla-monitor \
  --cli-binary-format raw-in-base64-out --payload file://input.json response.json
```

A late replay is safe: before it publishes, the sla-monitor checks again that it is not for a dry run that has not started, that the date is not excluded by a calendar, has no SLA verdict and still has a `RUN#` or trigger row, and that its run has not finished, and it drops a warning at or after the breach time. Replaying the same message twice while the run is still open publishes the alert twice.

## Module Outputs

| Output | Description |
|---|---|
| `control_table_name` | Name of the control DynamoDB table |
| `control_table_arn` | ARN of the control DynamoDB table |
| `joblog_table_name` | Name of the job log DynamoDB table |
| `rerun_table_name` | Name of the rerun DynamoDB table |
| `events_table_name` | Name of the events DynamoDB table |
| `events_table_arn` | ARN of the events DynamoDB table |
| `event_bus_name` | Name of the EventBridge event bus |
| `event_bus_arn` | ARN of the EventBridge event bus |
| `sfn_arn` | ARN of the pipeline state machine |
| `sfn_name` | Name of the pipeline state machine |
| `scheduler_group_name` | Name of the EventBridge Scheduler group for SLA alerts |
| `sla_monitor_arn` | ARN of the SLA monitor Lambda function |

Use these outputs to integrate Interlock with your existing infrastructure (e.g., create EventBridge rules, grant external services write access to the control table).

## Tear Down

With `deletion_protection` at its default of `true`, `terraform destroy` stops at the four tables. To remove a deployment, set it to `false` in the module block and apply, which turns protection off on every table:

```hcl
module "interlock" {
  source = "path/to/interlock/deploy/terraform"

  deletion_protection = false
  # ...
}
```

```bash
terraform apply
terraform destroy
```

`terraform destroy` then deletes the tables and all their data: pipeline configs, sensor data, run history, rerun requests and the event log. Back up anything you need first. A proof of concept that is torn down and redeployed often can keep `deletion_protection = false` from the start.
