# LocalStack Deploy

Runs the full Interlock stack (Lambdas, DynamoDB, EventBridge, SQS, Step
Functions, and SNS in e2e mode) against [LocalStack](https://localstack.cloud/) Community so the
system can be smoke-tested without an AWS account.

## Prerequisites

- Docker. `localstack-up` mounts the Docker socket (`/var/run/docker.sock`)
  into LocalStack, which starts each Lambda in its own container.
- Go (matching the project's toolchain version)
- `zip` and `curl`
- Python 3.11+
- `boto3` — `pip install -r deploy/localstack/requirements.txt`

## Quick start

From the repo root:

```
make -f deploy/localstack/Makefile localstack-all
```

This runs:

1. `localstack-up`: start LocalStack at `http://localhost:4566`, as
   container `interlock-localstack` with the alias `localstack` on the Docker
   network `interlock-net`
2. `localstack-build`: build the 6 Lambda zips under `deploy/localstack/dist/`
3. `localstack-deploy`: create all infra via boto3
4. `localstack-smoke`: check the deploy and invoke the watchdog

Tear everything down (`localstack-down` also removes every container on
`interlock-net`, which includes the Lambda containers LocalStack started):

```
make -f deploy/localstack/Makefile localstack-teardown
make -f deploy/localstack/Makefile localstack-down
```

## What gets deployed

| Kind | Names |
|---|---|
| Lambda | `local-interlock-{stream-router,orchestrator,sla-monitor,watchdog,event-sink,alert-dispatcher}` |
| DynamoDB | `local-interlock-{control,joblog,events,rerun}` (streams on control + joblog; index `live` on control) |
| EventBridge bus | `local-interlock-events` |
| EventBridge rule | `local-interlock-events-to-sink` → event-sink Lambda (an event it could not deliver goes to `local-interlock-event-sink-delivery-dlq`, after up to an hour of retries for a retryable error) |
| EventBridge rule | `local-interlock-events-to-alerts` → SQS alerts queue |
| EventBridge rule | `local-interlock-bad-run-row-to-alerts` (`WATCHDOG_DEGRADED` with `kind: bad-run-row`) → SQS alerts queue |
| SQS | `local-interlock-alerts`, `local-interlock-alert-dlq`, `local-interlock-event-sink-dlq`, `local-interlock-event-sink-delivery-dlq`, `local-interlock-alerts-capture` (e2e) |
| SQS redrive | `local-interlock-alerts` → `local-interlock-alert-dlq` after 10 receives |
| Lambda failure destination | event-sink → `local-interlock-event-sink-dlq` (an event that failed every try) |
| Step Functions | `local-interlock-pipeline` (from `deploy/statemachine.asl.json`) |
| Event source maps | control stream → stream-router, joblog stream → stream-router, SQS → alert-dispatcher |
| IAM | `lambda-role`, `sfn-role` (dummy LocalStack roles) |

`deploy.py` leaves an existing table as it is, so a control table created
before the `live` index lacks it: run `localstack-teardown` (or
`localstack-down`) once and deploy again.

All Lambdas receive `AWS_ENDPOINT_URL=http://localstack:4566` so the Go SDK
inside them calls LocalStack instead of real AWS. LocalStack starts the Lambda
containers on `interlock-net`, where `localstack` is its network alias.

## What's skipped vs production

- **EventBridge Scheduler**: Pro-only. `sla-monitor` and `watchdog` get
  `SKIP_SCHEDULER=true` so their schedule-creation paths no-op. Scheduled
  `SLA_WARNING` and `SLA_BREACH` alerts therefore do not fire locally; the
  `SLA_MET` or `SLA_BREACH` published when a run ends still does.
- **CloudWatch alarms** and alarm-driven EventBridge rules.
- **KMS-encrypted SQS** — the LocalStack stubbed KMS is not representative.
- **Reserved concurrency, the stream DLQs, secrets**: not meaningful for local
  smoke. The alert DLQ with its redrive, the event-sink DLQ with its
  failure destination, and the sink rule's delivery DLQ (without a queue
  policy, which LocalStack does not enforce) are deployed as in Terraform.
- **Pipeline configs and the mapping file**: `deploy.py` loads neither, so the
  Terraform plan-time checks do not run here. Write the mapping row by hand
  (unchecked) when a config names a calendar:
  `aws --endpoint-url http://localhost:4566 dynamodb put-item --table-name local-interlock-control --item '{"PK":{"S":"INTERLOCK#MAPPING"},"SK":{"S":"MAPPING"},"mapping":{"S":"{\"calendars\":{\"company-shutdown\":[\"2026-12-24\"]}}"}}'`

## e2e mode

`deploy.py deploy --e2e` wires the stack for the end-to-end harness. It
expects Lambdas built with `EXTRA_TAGS=e2e bash deploy/localstack/build.sh`
(tags `lambda.norpc,e2e`). Compared with a normal deploy it:

- creates `local-interlock-schedules` (hash key `name`), where the e2e builds
  of `sla-monitor` and `watchdog` record schedules instead of calling
  EventBridge Scheduler, and drops `SKIP_SCHEDULER`;
- sets `E2E_CLOCK_URL` (`$E2E_MOCK_URL/clock`, default
  `http://mock:8080/clock`), `E2E_SCHEDULE_TABLE`,
  `JOB_CHECK_INTERVAL_SECONDS=5` and `RETRY_DELAY_MAX_SECONDS=5` (which can
  only shorten the wait before a job-failure retry) on every Lambda;
- skips the watchdog schedule rule, since the harness invokes the watchdog;
- gives the alert-dispatcher a dummy token, a channel and `E2E_SLACK_URL`
  (`$E2E_MOCK_URL/slack/api`), so its e2e build posts to the mock, and
  `E2E_ALERT_RETRY_MAX_SECONDS=2`, so its e2e build waits at most 2 seconds
  between tries of a refused post (Slack's `Retry-After` still sets the least
  wait) instead of 60 seconds doubling to 15 minutes, and adds
  `local-interlock-alerts-capture` as a second alert rule target;
- routes problem events to SNS as Terraform's `alert_sns_topic_arns` rules
  do, for the levels `critical` and `high`: topics
  `local-interlock-alerts-{critical,high}`, rules
  `local-interlock-sns-{critical,high}` on the bus (the 15 types in
  `SNS_DETAIL_TYPES`, `detail.criticality` set to the level, the event's
  summary as the message), and a queue per topic,
  `local-interlock-sns-capture-{critical,high}`, subscribed to it alone with
  raw delivery. A message on one is the summary as a JSON string, quotes
  included. The queues have no policy, which LocalStack does not enforce.

Tear down first when switching an existing stack between modes: a redeploy
does not remove the watchdog rule a normal deploy created, nor the SNS
topics, rules, capture queues and alert capture target an e2e deploy created.
`teardown` deletes the SNS topics and capture queues last and needs `sns` in
LocalStack's `SERVICES` (as `localstack-up` and the e2e compose file set it);
without it, everything else is gone by the time that step fails.

## Verifying

```
python deploy/localstack/deploy.py smoke
```

The smoke check ensures:

1. All 6 Interlock Lambdas are present.
2. All 4 DynamoDB tables are present (the e2e schedules table is ignored).
3. `stream-router` has `AWS_ENDPOINT_URL` set in its environment.
4. The watchdog runs: it is invoked synchronously with an empty scheduled
   event and must return without a function error. This fails when LocalStack
   cannot start Lambda containers (no Docker socket) or a Lambda cannot reach
   LocalStack at `AWS_ENDPOINT_URL`. The first invoke starts a container, so it
   can take a minute.

## Environment variables

| Var | Default | Purpose |
|---|---|---|
| `INTERLOCK_ENV`         | `local`                   | Prefix for all resource names |
| `AWS_ENDPOINT_URL`      | `http://localhost:4566`   | LocalStack URL the deploy script talks to |
| `LAMBDA_AWS_ENDPOINT_URL` | `http://localstack:4566` | The URL Lambdas use from inside their container |
| `E2E_MOCK_URL`          | `http://mock:8080`        | Mock clock, job server and Slack API, as Lambdas reach it (`--e2e` only) |
