#!/usr/bin/env python3
"""Deploy Interlock infrastructure to LocalStack.

Mirrors the production Terraform stack (deploy/terraform/) using boto3. Resource
names, stream view types, batch sizes, and Lambda env vars match the production
shape so code behaves the same locally.

Skipped relative to production (Pro-only or not useful locally):
  - EventBridge Scheduler (Pro-only). The sla-monitor and watchdog Lambdas get
    SKIP_SCHEDULER=true so their schedule-creation paths no-op (except under
    --e2e, below).
  - CloudWatch alarms / alarm-driven EventBridge rules.
  - KMS-encrypted SQS queues (LocalStack community uses a stubbed KMS).

`deploy --e2e` targets Lambdas built with EXTRA_TAGS=e2e: every Lambda reads
time from the mock server (E2E_MOCK_URL), schedules land in the schedules
table instead of EventBridge Scheduler, and the watchdog rule is left out
because the e2e harness invokes the watchdog itself. The alert-dispatcher gets
a dummy Slack token, posts to the mock's Slack API and waits at most
E2E_ALERT_RETRY_MAX_SECONDS between tries of a refused post, and the alert
rule also sends to a capture queue the harness reads. It also routes critical and high
problem events to SNS topics, as Terraform does, each topic delivering to a
capture queue of its level that the harness reads.

Usage:
    python deploy.py deploy         # create all resources (idempotent)
    python deploy.py deploy --e2e   # same, wired for the e2e harness
    python deploy.py teardown       # delete all resources
    python deploy.py smoke          # check what was deployed, invoke the watchdog
"""
from __future__ import annotations

import argparse
import io
import json
import os
import platform
import sys
import time
import zipfile
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

ENVIRONMENT = os.environ.get("INTERLOCK_ENV", "local")
PREFIX = f"{ENVIRONMENT}-interlock"

REGION = "us-east-1"
ENDPOINT_URL = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
# The endpoint Lambdas use when calling AWS services from *inside* the
# LocalStack container network. The Makefile target starts the container
# `interlock-localstack` with the network alias `localstack` on interlock-net,
# so the Lambda Docker containers reach it as `http://localstack:4566`.
# Override with LAMBDA_AWS_ENDPOINT_URL if running a different topology.
LAMBDA_ENDPOINT_URL = os.environ.get(
    "LAMBDA_AWS_ENDPOINT_URL", "http://localstack:4566"
)

DIST_DIR = Path(__file__).resolve().parent / "dist"
STATE_MACHINE_FILE = Path(__file__).resolve().parent.parent / "statemachine.asl.json"

DUMMY_ACCOUNT_ID = "000000000000"

# Step Functions execution timeout, as Terraform's sfn_timeout_seconds default.
# The Lambdas read it to reject configs whose windows do not fit it.
SFN_TIMEOUT_SECONDS = "14400"
LAMBDA_ROLE_NAME = "lambda-role"
LAMBDA_ROLE_ARN = f"arn:aws:iam::{DUMMY_ACCOUNT_ID}:role/{LAMBDA_ROLE_NAME}"
SFN_ROLE_NAME = "sfn-role"
SFN_ROLE_ARN = f"arn:aws:iam::{DUMMY_ACCOUNT_ID}:role/{SFN_ROLE_NAME}"

LAMBDA_HANDLERS = [
    "stream-router",
    "orchestrator",
    "sla-monitor",
    "watchdog",
    "event-sink",
    "alert-dispatcher",
]

# Table names — match Terraform exactly
TABLE_CONTROL = f"{PREFIX}-control"
TABLE_JOBLOG = f"{PREFIX}-joblog"
TABLE_EVENTS = f"{PREFIX}-events"
TABLE_RERUN = f"{PREFIX}-rerun"
# e2e only: stands in for EventBridge Scheduler (see internal/e2ehooks)
TABLE_SCHEDULES = f"{PREFIX}-schedules"

# e2e only: the mock clock and job server, as Lambdas reach it
E2E_MOCK_URL = os.environ.get("E2E_MOCK_URL", "http://mock:8080")
E2E_JOB_CHECK_INTERVAL_SECONDS = "5"
E2E_RETRY_DELAY_MAX_SECONDS = "5"
# The longest wait between tries of a refused Slack post in an e2e build of the
# alert-dispatcher, instead of 60 s doubling to 900 s.
E2E_ALERT_RETRY_MAX_SECONDS = "2"

# EventBridge
EVENT_BUS_NAME = f"{PREFIX}-events"
RULE_ALL_EVENTS = f"{PREFIX}-events-to-sink"
RULE_ALERT_EVENTS = f"{PREFIX}-events-to-alerts"
RULE_ALERT_BAD_RUN_ROW = f"{PREFIX}-bad-run-row-to-alerts"

# SQS, as alert_dlq and alert in deploy/terraform/alerting.tf and
# event_sink_dlq in lambda.tf
DLQ_ATTRIBUTES = {"MessageRetentionPeriod": "1209600"}
ALERT_DLQ_NAME = f"{PREFIX}-alert-dlq"
ALERT_DLQ_MAX_RECEIVES = 10
ALERT_QUEUE_NAME = f"{PREFIX}-alerts"
ALERT_QUEUE_ATTRIBUTES = {
    "MessageRetentionPeriod": "86400",
    "VisibilityTimeout": "180",
}
EVENT_SINK_DLQ_NAME = f"{PREFIX}-event-sink-dlq"
# Events EventBridge could not hand to the event-sink, as event_sink_delivery_dlq
# and the sink targets' retry policy in deploy/terraform/eventbridge.tf
EVENT_SINK_DELIVERY_DLQ_NAME = f"{PREFIX}-event-sink-delivery-dlq"
SINK_RETRY_POLICY = {"MaximumEventAgeInSeconds": 3600, "MaximumRetryAttempts": 185}
# e2e only: a second target of the alert rule, since the dispatcher consumes
# the alert queue
ALERT_CAPTURE_QUEUE_NAME = f"{PREFIX}-alerts-capture"
# e2e only: the dispatcher posts to the mock (E2E_SLACK_URL). Not a real token.
E2E_SLACK_BOT_TOKEN = "xoxb-e2e-dummy"
E2E_SLACK_CHANNEL_ID = "C0E2EALERTS"

# Step Functions
STATE_MACHINE_NAME = f"{PREFIX}-pipeline"

# Alert-worthy detail-types. Must match alert_events in
# deploy/terraform/eventbridge.tf (deploy/alert_allowlist_test.go checks this).
ALERT_DETAIL_TYPES = [
    "SLA_WARNING",
    "SLA_BREACH",
    "SLA_MET",
    "JOB_FAILED",
    "JOB_CANCELLED",
    "JOB_OUTCOME_UNKNOWN",
    "JOB_RUNNING_LONG",
    "VALIDATION_EXHAUSTED",
    "RETRY_EXHAUSTED",
    "INFRA_FAILURE",
    "SFN_TIMEOUT",
    "SCHEDULE_MISSED",
    "DATA_DRIFT",
    "POST_RUN_DRIFT",
    "POST_RUN_FAILED",
    "POST_RUN_SENSOR_MISSING",
    "RERUN_ACCEPTED",
    "RERUN_REJECTED",
    "JOB_COMPLETED",
    "LATE_DATA_ARRIVAL",
    "TRIGGER_RECOVERED",
    "BASELINE_CAPTURE_FAILED",
    "PIPELINE_EXCLUDED",
    "SENSOR_DEADLINE_EXPIRED",
    "IRREGULAR_SCHEDULE_MISSED",
    "RELATIVE_SLA_WARNING",
    "RELATIVE_SLA_BREACH",
    "DRY_RUN_WOULD_TRIGGER",
    "DRY_RUN_LATE_DATA",
    "DRY_RUN_SLA_PROJECTION",
    "DRY_RUN_DRIFT",
    "DRY_RUN_COMPLETED",
    "DRY_RUN_WOULD_RERUN",
    "DRY_RUN_RERUN_REJECTED",
    "DRY_RUN_WOULD_RETRY",
    "DRY_RUN_RETRY_EXHAUSTED",
    "CONFIG_INVALID",
    "SENSOR_INVALID",
    "MANUAL_RERUN_REQUIRED",
    "ALERT_REMINDER",
    "REMINDERS_STOPPED",
]

# e2e only: the per-level SNS routing of deploy/terraform/eventbridge.tf, for
# the levels that have topics here. Each topic delivers raw to a capture queue
# of its own level, which the e2e harness reads.
SNS_LEVELS = ("critical", "high")

# Problem detail-types sent to SNS. Must match local.sns_problem_types in
# deploy/terraform/eventbridge.tf (deploy/sns_types_test.go checks this).
SNS_DETAIL_TYPES = [
    "JOB_FAILED",
    "JOB_CANCELLED",
    "JOB_OUTCOME_UNKNOWN",
    "INFRA_FAILURE",
    "SFN_TIMEOUT",
    "POST_RUN_FAILED",
    "RETRY_EXHAUSTED",
    "VALIDATION_EXHAUSTED",
    "SCHEDULE_MISSED",
    "IRREGULAR_SCHEDULE_MISSED",
    "SENSOR_DEADLINE_EXPIRED",
    "SLA_BREACH",
    "RELATIVE_SLA_BREACH",
    "MANUAL_RERUN_REQUIRED",
    "CONFIG_INVALID",
    "SENSOR_INVALID",
    "WATCHDOG_DEGRADED",
    "ALERT_REMINDER",
    "REMINDERS_STOPPED",
]


def _sns_topic_name(level: str) -> str:
    return f"{PREFIX}-alerts-{level}"


def _sns_rule_name(level: str) -> str:
    return f"{PREFIX}-sns-{level}"


def _sns_capture_queue_name(level: str) -> str:
    return f"{PREFIX}-sns-capture-{level}"


# ---------------------------------------------------------------------------
# boto3 clients
# ---------------------------------------------------------------------------


def _client(service: str, *, read_timeout: int = 60, max_attempts: int = 3):
    """Build a boto3 client targeted at LocalStack with dummy credentials."""
    return boto3.client(
        service,
        region_name=REGION,
        endpoint_url=ENDPOINT_URL,
        aws_access_key_id="test",
        aws_secret_access_key="test",
        config=Config(
            read_timeout=read_timeout,
            retries={"max_attempts": max_attempts, "mode": "standard"},
        ),
    )


def detect_lambda_architecture() -> str:
    """Return the Lambda architecture string matching the host machine.

    LocalStack's Lambda executor runs binaries inside Docker containers on the
    host kernel, so the bootstrap binary must match host arch.
    """
    machine = platform.machine().lower()
    if machine in ("arm64", "aarch64"):
        return "arm64"
    return "x86_64"


# ---------------------------------------------------------------------------
# IAM
# ---------------------------------------------------------------------------


def ensure_iam_roles() -> None:
    iam = _client("iam")

    lambda_trust = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"Service": "lambda.amazonaws.com"},
                "Action": "sts:AssumeRole",
            }
        ],
    }
    sfn_trust = {
        "Version": "2012-10-17",
        "Statement": [
            {
                "Effect": "Allow",
                "Principal": {"Service": "states.amazonaws.com"},
                "Action": "sts:AssumeRole",
            }
        ],
    }

    for role_name, trust in ((LAMBDA_ROLE_NAME, lambda_trust), (SFN_ROLE_NAME, sfn_trust)):
        try:
            iam.create_role(
                RoleName=role_name,
                AssumeRolePolicyDocument=json.dumps(trust),
                Description=f"LocalStack dummy role for {role_name}",
            )
            print(f"  [iam] created role {role_name}")
        except ClientError as e:
            if e.response["Error"]["Code"] == "EntityAlreadyExists":
                print(f"  [iam] role {role_name} already exists")
            else:
                raise


def delete_iam_roles() -> None:
    iam = _client("iam")
    for role_name in (LAMBDA_ROLE_NAME, SFN_ROLE_NAME):
        try:
            iam.delete_role(RoleName=role_name)
            print(f"  [iam] deleted role {role_name}")
        except ClientError as e:
            if e.response["Error"]["Code"] in ("NoSuchEntity", "ResourceNotFoundException"):
                pass
            else:
                raise


# ---------------------------------------------------------------------------
# DynamoDB
# ---------------------------------------------------------------------------


def _table_spec(name: str, with_events_gsi: bool = False) -> dict[str, Any]:
    attrs = [
        {"AttributeName": "PK", "AttributeType": "S"},
        {"AttributeName": "SK", "AttributeType": "S"},
    ]
    spec: dict[str, Any] = {
        "TableName": name,
        "BillingMode": "PAY_PER_REQUEST",
        "KeySchema": [
            {"AttributeName": "PK", "KeyType": "HASH"},
            {"AttributeName": "SK", "KeyType": "RANGE"},
        ],
        "AttributeDefinitions": attrs,
        "StreamSpecification": {
            "StreamEnabled": True,
            "StreamViewType": "NEW_IMAGE",
        },
    }
    if name == TABLE_CONTROL:
        # The sparse live index: only rows with a live attribute are on it,
        # and every CONFIG row carries live = CONFIG.
        spec["AttributeDefinitions"] = attrs + [{"AttributeName": "live", "AttributeType": "S"}]
        spec["GlobalSecondaryIndexes"] = [
            {
                "IndexName": "live",
                "KeySchema": [{"AttributeName": "live", "KeyType": "HASH"}],
                "Projection": {"ProjectionType": "ALL"},
            }
        ]
    if with_events_gsi:
        spec["AttributeDefinitions"] = attrs + [
            {"AttributeName": "eventType", "AttributeType": "S"},
            {"AttributeName": "timestamp", "AttributeType": "N"},
        ]
        spec["GlobalSecondaryIndexes"] = [
            {
                "IndexName": "GSI1",
                "KeySchema": [
                    {"AttributeName": "eventType", "KeyType": "HASH"},
                    {"AttributeName": "timestamp", "KeyType": "RANGE"},
                ],
                "Projection": {"ProjectionType": "ALL"},
            }
        ]
        # Events table has no stream in production
        spec.pop("StreamSpecification")
    return spec


def ensure_tables() -> dict[str, str]:
    """Create the four DynamoDB tables. Returns stream_arn for streamed tables."""
    ddb = _client("dynamodb")
    stream_arns: dict[str, str] = {}

    specs = [
        (TABLE_CONTROL, False, True),
        (TABLE_JOBLOG, False, True),
        (TABLE_RERUN, False, False),
        (TABLE_EVENTS, True, False),
    ]

    for table_name, is_events, has_stream in specs:
        spec = _table_spec(table_name, with_events_gsi=is_events)
        try:
            ddb.create_table(**spec)
            print(f"  [ddb] created table {table_name}")
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceInUseException":
                print(f"  [ddb] table {table_name} already exists")
            else:
                raise

        # Wait for ACTIVE
        waiter = ddb.get_waiter("table_exists")
        waiter.wait(TableName=table_name, WaiterConfig={"Delay": 1, "MaxAttempts": 30})

        if has_stream:
            desc = ddb.describe_table(TableName=table_name)
            stream_arns[table_name] = desc["Table"]["LatestStreamArn"]

    return stream_arns


def ensure_schedules_table() -> None:
    """Create the e2e schedules table: hash key `name` only, no stream, no TTL."""
    ddb = _client("dynamodb")
    try:
        ddb.create_table(
            TableName=TABLE_SCHEDULES,
            BillingMode="PAY_PER_REQUEST",
            KeySchema=[{"AttributeName": "name", "KeyType": "HASH"}],
            AttributeDefinitions=[{"AttributeName": "name", "AttributeType": "S"}],
        )
        print(f"  [ddb] created table {TABLE_SCHEDULES}")
    except ClientError as e:
        if e.response["Error"]["Code"] != "ResourceInUseException":
            raise
        print(f"  [ddb] table {TABLE_SCHEDULES} already exists")
    waiter = ddb.get_waiter("table_exists")
    waiter.wait(TableName=TABLE_SCHEDULES, WaiterConfig={"Delay": 1, "MaxAttempts": 30})


def delete_tables() -> None:
    ddb = _client("dynamodb")
    for table_name in (TABLE_CONTROL, TABLE_JOBLOG, TABLE_RERUN, TABLE_EVENTS, TABLE_SCHEDULES):
        try:
            ddb.delete_table(TableName=table_name)
            print(f"  [ddb] deleted table {table_name}")
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                pass
            else:
                raise


# ---------------------------------------------------------------------------
# SQS
# ---------------------------------------------------------------------------


def ensure_queue(name: str, attributes: dict[str, str]) -> tuple[str, str]:
    """Create an SQS queue with attributes. Returns (queue_url, queue_arn)."""
    sqs = _client("sqs")
    try:
        queue_url = sqs.create_queue(QueueName=name, Attributes=attributes)["QueueUrl"]
        print(f"  [sqs] created queue {name}")
    except ClientError as e:
        if e.response["Error"]["Code"] in (
            "QueueAlreadyExists",
            "ResourceAlreadyExistsException",
        ):
            queue_url = sqs.get_queue_url(QueueName=name)["QueueUrl"]
            print(f"  [sqs] queue {name} already exists")
        else:
            raise

    # An existing queue keeps the attributes it was created with until set here.
    if attributes:
        sqs.set_queue_attributes(QueueUrl=queue_url, Attributes=attributes)
    attrs = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])
    return queue_url, attrs["Attributes"]["QueueArn"]


def ensure_alert_queue() -> tuple[str, str]:
    """Create the alert DLQ, then the alert SQS queue that moves a message
    there after ALERT_DLQ_MAX_RECEIVES receives. Returns (queue_url, queue_arn)."""
    _, dlq_arn = ensure_queue(ALERT_DLQ_NAME, DLQ_ATTRIBUTES)
    redrive = {"deadLetterTargetArn": dlq_arn, "maxReceiveCount": ALERT_DLQ_MAX_RECEIVES}
    return ensure_queue(ALERT_QUEUE_NAME, {**ALERT_QUEUE_ATTRIBUTES, "RedrivePolicy": json.dumps(redrive)})


def ensure_event_sink_failure_destination() -> None:
    """Send an event the event-sink failed on every try (Lambda's default 2
    retries) to its DLQ, as Terraform's event invoke config does."""
    _, dlq_arn = ensure_queue(EVENT_SINK_DLQ_NAME, DLQ_ATTRIBUTES)
    _client("lambda").put_function_event_invoke_config(
        FunctionName=f"{PREFIX}-event-sink",
        DestinationConfig={"OnFailure": {"Destination": dlq_arn}},
    )
    print(f"  [lambda] event-sink failures -> {EVENT_SINK_DLQ_NAME}")


def delete_queues() -> None:
    for name in (
        ALERT_QUEUE_NAME,
        ALERT_DLQ_NAME,
        ALERT_CAPTURE_QUEUE_NAME,
        EVENT_SINK_DLQ_NAME,
        EVENT_SINK_DELIVERY_DLQ_NAME,
    ):
        _delete_queue(name)


def _delete_queue(name: str) -> None:
    sqs = _client("sqs")
    try:
        url = sqs.get_queue_url(QueueName=name)["QueueUrl"]
        sqs.delete_queue(QueueUrl=url)
        print(f"  [sqs] deleted queue {name}")
    except ClientError as e:
        code = e.response["Error"]["Code"]
        if code in (
            "AWS.SimpleQueueService.NonExistentQueue",
            "QueueDoesNotExist",
            "ResourceNotFoundException",
        ):
            return
        raise


# ---------------------------------------------------------------------------
# EventBridge
# ---------------------------------------------------------------------------


def ensure_event_bus() -> str:
    events = _client("events")
    try:
        resp = events.create_event_bus(Name=EVENT_BUS_NAME)
        print(f"  [events] created bus {EVENT_BUS_NAME}")
        return resp["EventBusArn"]
    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceAlreadyExistsException":
            desc = events.describe_event_bus(Name=EVENT_BUS_NAME)
            print(f"  [events] bus {EVENT_BUS_NAME} already exists")
            return desc["Arn"]
        raise


def ensure_event_rule_to_sink(event_sink_arn: str) -> None:
    # No queue policy: LocalStack does not enforce one.
    _, dlq_arn = ensure_queue(EVENT_SINK_DELIVERY_DLQ_NAME, DLQ_ATTRIBUTES)
    events = _client("events")
    pattern = {"source": ["interlock"]}
    events.put_rule(
        Name=RULE_ALL_EVENTS,
        EventBusName=EVENT_BUS_NAME,
        EventPattern=json.dumps(pattern),
        State="ENABLED",
        Description="Route all interlock events to the event-sink Lambda",
    )
    events.put_targets(
        Rule=RULE_ALL_EVENTS,
        EventBusName=EVENT_BUS_NAME,
        Targets=[{
            "Id": "event-sink-lambda",
            "Arn": event_sink_arn,
            "DeadLetterConfig": {"Arn": dlq_arn},
            "RetryPolicy": SINK_RETRY_POLICY,
        }],
    )
    print(f"  [events] rule {RULE_ALL_EVENTS} -> event-sink, undelivered -> {EVENT_SINK_DELIVERY_DLQ_NAME}")


def ensure_event_rule_to_alerts(alert_queue_arn: str, capture_queue_arn: str | None) -> None:
    events = _client("events")
    # As alert_events and alert_bad_run_row in deploy/terraform/eventbridge.tf:
    # WATCHDOG_DEGRADED goes to Slack only for a RUN# row that cannot be read.
    rules = {
        RULE_ALERT_EVENTS: {"source": ["interlock"], "detail-type": ALERT_DETAIL_TYPES},
        RULE_ALERT_BAD_RUN_ROW: {
            "source": ["interlock"],
            "detail-type": ["WATCHDOG_DEGRADED"],
            "detail": {"detail": {"kind": ["bad-run-row"]}},
        },
    }
    for name, pattern in rules.items():
        events.put_rule(
            Name=name,
            EventBusName=EVENT_BUS_NAME,
            EventPattern=json.dumps(pattern),
            State="ENABLED",
            Description="Route alert-worthy interlock events to SQS",
        )
        events.put_targets(
            Rule=name,
            EventBusName=EVENT_BUS_NAME,
            Targets=[{"Id": "alert-sqs", "Arn": alert_queue_arn}]
            + ([{"Id": "alert-capture", "Arn": capture_queue_arn}] if capture_queue_arn else []),
        )
        print(f"  [events] rule {name} -> alert SQS")


def ensure_sns_routing() -> None:
    """e2e only: a topic and rule per SNS level, as Terraform builds them, with
    each topic delivering raw to its own capture queue. Each call is idempotent."""
    sqs, sns, events = _client("sqs"), _client("sns"), _client("events")
    for level in SNS_LEVELS:
        queue = _sns_capture_queue_name(level)
        # No queue policy: LocalStack does not enforce one. Real AWS would need
        # one allowing sqs:SendMessage from sns.amazonaws.com for the topic.
        queue_url = sqs.create_queue(QueueName=queue)["QueueUrl"]
        attrs = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])
        queue_arn = attrs["Attributes"]["QueueArn"]
        topic_arn = sns.create_topic(Name=_sns_topic_name(level))["TopicArn"]
        sns.subscribe(
            TopicArn=topic_arn,
            Protocol="sqs",
            Endpoint=queue_arn,
            Attributes={"RawMessageDelivery": "true"},
        )
        rule = _sns_rule_name(level)
        pattern = {
            "source": ["interlock"],
            "detail-type": SNS_DETAIL_TYPES,
            "detail": {"criticality": [level]},
        }
        events.put_rule(
            Name=rule,
            EventBusName=EVENT_BUS_NAME,
            EventPattern=json.dumps(pattern),
            State="ENABLED",
            Description=f"Route {level} interlock problem events to SNS",
        )
        events.put_targets(
            Rule=rule,
            EventBusName=EVENT_BUS_NAME,
            Targets=[{
                "Id": "sns-0",
                "Arn": topic_arn,
                "InputTransformer": {
                    "InputPathsMap": {"summary": "$.detail.summary"},
                    "InputTemplate": '"<summary>"',
                },
            }],
        )
        print(f"  [events] rule {rule} -> SNS {_sns_topic_name(level)} -> {queue}")


def delete_sns_routing() -> None:
    """Delete the e2e SNS topics (and so their subscriptions) and the capture
    queues. The rules go with the other bus rules in delete_event_resources."""
    sns = _client("sns")
    for level in SNS_LEVELS:
        name = _sns_topic_name(level)
        try:
            sns.delete_topic(TopicArn=f"arn:aws:sns:{REGION}:{DUMMY_ACCOUNT_ID}:{name}")
            print(f"  [sns] deleted topic {name}")
        except ClientError as e:
            if e.response["Error"]["Code"] != "NotFound":
                raise
        _delete_queue(_sns_capture_queue_name(level))


RULE_WATCHDOG_SCHEDULE = f"{PREFIX}-watchdog-schedule"


def ensure_watchdog_schedule(watchdog_arn: str) -> None:
    """Create a 1-minute EventBridge schedule rule for the watchdog Lambda.

    This replaces the production Terraform ``aws_cloudwatch_event_rule`` for
    the watchdog. Running every minute in LocalStack ensures the watchdog
    fires during the E2E test window.
    """
    events = _client("events")
    events.put_rule(
        Name=RULE_WATCHDOG_SCHEDULE,
        ScheduleExpression="rate(1 minute)",
        State="ENABLED",
        Description="Invoke watchdog Lambda every minute for local E2E testing",
    )
    events.put_targets(
        Rule=RULE_WATCHDOG_SCHEDULE,
        Targets=[{"Id": "watchdog", "Arn": watchdog_arn}],
    )
    # Grant EventBridge permission to invoke the Lambda
    lam = _client("lambda")
    try:
        lam.add_permission(
            FunctionName=f"{PREFIX}-watchdog",
            StatementId="watchdog-schedule",
            Action="lambda:InvokeFunction",
            Principal="events.amazonaws.com",
        )
    except ClientError:
        pass  # Permission may already exist
    print(f"  [events] watchdog schedule rule (rate 1 min)")


def delete_event_resources() -> None:
    events = _client("events")
    # Clean up watchdog schedule (default bus, not custom)
    for rule_name_default_bus in (RULE_WATCHDOG_SCHEDULE,):
        try:
            targets = events.list_targets_by_rule(Rule=rule_name_default_bus)
            ids = [t["Id"] for t in targets.get("Targets", [])]
            if ids:
                events.remove_targets(Rule=rule_name_default_bus, Ids=ids)
            events.delete_rule(Name=rule_name_default_bus)
            print(f"  [events] deleted rule {rule_name_default_bus}")
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                pass
            else:
                raise

    sns_rules = tuple(_sns_rule_name(level) for level in SNS_LEVELS)
    for rule_name in (RULE_ALL_EVENTS, RULE_ALERT_EVENTS, RULE_ALERT_BAD_RUN_ROW, *sns_rules):
        try:
            targets = events.list_targets_by_rule(Rule=rule_name, EventBusName=EVENT_BUS_NAME)
            ids = [t["Id"] for t in targets.get("Targets", [])]
            if ids:
                events.remove_targets(Rule=rule_name, EventBusName=EVENT_BUS_NAME, Ids=ids)
            events.delete_rule(Name=rule_name, EventBusName=EVENT_BUS_NAME)
            print(f"  [events] deleted rule {rule_name}")
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                continue
            raise
    try:
        events.delete_event_bus(Name=EVENT_BUS_NAME)
        print(f"  [events] deleted bus {EVENT_BUS_NAME}")
    except ClientError as e:
        if e.response["Error"]["Code"] == "ResourceNotFoundException":
            return
        raise


# ---------------------------------------------------------------------------
# Lambda
# ---------------------------------------------------------------------------


def _zip_bytes(zip_path: Path) -> bytes:
    return zip_path.read_bytes()


def _lambda_env(
    handler: str, sfn_arn: str | None, *, alert_queue_url: str = "", e2e: bool = False
) -> dict[str, str]:
    """Environment variables for a Lambda. Matches production Terraform, plus
    AWS_ENDPOINT_URL so the Go SDK calls the LocalStack container instead of
    real AWS. With e2e, also the hooks an EXTRA_TAGS=e2e build reads. Only the
    alert-dispatcher gets alert_queue_url.
    """
    base = {
        # CRITICAL: force the AWS SDK inside the Lambda to talk to LocalStack
        "AWS_ENDPOINT_URL": LAMBDA_ENDPOINT_URL,
        "AWS_REGION": REGION,
        "CONTROL_TABLE": TABLE_CONTROL,
        "JOBLOG_TABLE": TABLE_JOBLOG,
        "RERUN_TABLE": TABLE_RERUN,
        "EVENTS_TABLE": TABLE_EVENTS,
        "EVENT_BUS_NAME": EVENT_BUS_NAME,
        "EVENTS_TTL_DAYS": "30",
    }
    if sfn_arn:
        base["STATE_MACHINE_ARN"] = sfn_arn
    base["SFN_TIMEOUT_SECONDS"] = SFN_TIMEOUT_SECONDS

    if handler == "orchestrator":
        # Allow HTTP triggers to reach Docker-internal addresses (mock-job-server).
        # Production never sets this; SSRF protection stays active in real AWS.
        base["DISABLE_SSRF_PROTECTION"] = "true"

    if handler in ("sla-monitor", "watchdog") and not e2e:
        # EventBridge Scheduler is Pro-only, so outside e2e both Lambdas that
        # create schedules are told to no-op those paths.
        base["SKIP_SCHEDULER"] = "true"
    if handler == "sla-monitor" or (e2e and handler == "watchdog"):
        # Under e2e both Lambdas that schedule write to the schedules table
        # instead and need a target and role to record. Dummy ARNs satisfy
        # the envcheck guard so sla-monitor can boot on LocalStack Community.
        base["SLA_MONITOR_ARN"] = (
            f"arn:aws:lambda:{REGION}:{DUMMY_ACCOUNT_ID}:function:{PREFIX}-sla-monitor"
        )
        base["SCHEDULER_ROLE_ARN"] = (
            f"arn:aws:iam::{DUMMY_ACCOUNT_ID}:role/dummy-scheduler-role"
        )
        base["SCHEDULER_GROUP_NAME"] = "default"
    if handler == "watchdog":
        # The watchdog creates the SLA schedules, so envcheck requires their
        # DLQ, e2e or not. Nothing sends to it here (no Scheduler, and the
        # harness invokes sla-monitor directly), so the queue is not created.
        base["SLA_SCHEDULE_DLQ_ARN"] = (
            f"arn:aws:sqs:{REGION}:{DUMMY_ACCOUNT_ID}:{PREFIX}-sla-schedule-dlq"
        )
    if handler == "alert-dispatcher":
        base["ALERT_QUEUE_URL"] = alert_queue_url
        # Outside e2e there is no Slack token, so the dispatcher runs in
        # logging-only mode, as with the Terraform defaults. An e2e build posts
        # to the mock, with a dummy token set as Terraform sets slack_bot_token.
        base["SLACK_CHANNEL_ID"] = E2E_SLACK_CHANNEL_ID if e2e else ""
        base["SLACK_BOT_TOKEN"] = E2E_SLACK_BOT_TOKEN if e2e else ""
        base["SLACK_SECRET_ARN"] = ""
        if e2e:
            base["E2E_SLACK_URL"] = f"{E2E_MOCK_URL}/slack/api"
            base["E2E_ALERT_RETRY_MAX_SECONDS"] = E2E_ALERT_RETRY_MAX_SECONDS

    if e2e:
        base["E2E_CLOCK_URL"] = f"{E2E_MOCK_URL}/clock"
        base["E2E_SCHEDULE_TABLE"] = TABLE_SCHEDULES
        base["JOB_CHECK_INTERVAL_SECONDS"] = E2E_JOB_CHECK_INTERVAL_SECONDS
        base["RETRY_DELAY_MAX_SECONDS"] = E2E_RETRY_DELAY_MAX_SECONDS

    return base


def ensure_lambdas(
    sfn_arn: str | None, *, alert_queue_url: str, e2e: bool = False
) -> dict[str, str]:
    """Create or update all 6 Lambdas. Returns {handler: function_arn}."""
    lam = _client("lambda")
    arch = detect_lambda_architecture()
    arns: dict[str, str] = {}

    timeout_by_handler = {
        "stream-router": 60,
        "orchestrator": 120,
        "sla-monitor": 30,
        "watchdog": 60,
        "event-sink": 30,
        "alert-dispatcher": 30,
    }
    memory_by_handler = {
        "event-sink": 128,
        "alert-dispatcher": 128,
    }

    for handler in LAMBDA_HANDLERS:
        fn_name = f"{PREFIX}-{handler}"
        zip_path = DIST_DIR / f"{handler}.zip"
        if not zip_path.exists():
            raise FileNotFoundError(f"missing build artifact: {zip_path} — run build.sh first")
        code_bytes = _zip_bytes(zip_path)
        env = _lambda_env(handler, sfn_arn, alert_queue_url=alert_queue_url, e2e=e2e)

        try:
            resp = lam.create_function(
                FunctionName=fn_name,
                Runtime="provided.al2023",
                Role=LAMBDA_ROLE_ARN,
                Handler="bootstrap",
                Code={"ZipFile": code_bytes},
                Timeout=timeout_by_handler.get(handler, 60),
                MemorySize=memory_by_handler.get(handler, 256),
                Environment={"Variables": env},
                Architectures=[arch],
                Publish=False,
            )
            print(f"  [lambda] created {fn_name}")
            arns[handler] = resp["FunctionArn"]
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceConflictException":
                lam.update_function_code(FunctionName=fn_name, ZipFile=code_bytes)
                lam.update_function_configuration(
                    FunctionName=fn_name,
                    Environment={"Variables": env},
                    Timeout=timeout_by_handler.get(handler, 60),
                    MemorySize=memory_by_handler.get(handler, 256),
                )
                desc = lam.get_function(FunctionName=fn_name)
                arns[handler] = desc["Configuration"]["FunctionArn"]
                print(f"  [lambda] updated {fn_name}")
            else:
                raise

        # Wait until Lambda is ready before event source mapping attaches
        for _ in range(30):
            desc = lam.get_function(FunctionName=fn_name)
            state = desc["Configuration"].get("State", "Active")
            last = desc["Configuration"].get("LastUpdateStatus", "Successful")
            if state == "Active" and last == "Successful":
                break
            time.sleep(1)

    return arns


def delete_lambdas() -> None:
    lam = _client("lambda")
    for handler in LAMBDA_HANDLERS:
        fn_name = f"{PREFIX}-{handler}"
        try:
            lam.delete_function(FunctionName=fn_name)
            print(f"  [lambda] deleted {fn_name}")
        except ClientError as e:
            if e.response["Error"]["Code"] == "ResourceNotFoundException":
                continue
            raise


# ---------------------------------------------------------------------------
# Event source mappings
# ---------------------------------------------------------------------------


def _find_mapping(lam, source_arn: str, function_name: str) -> str | None:
    resp = lam.list_event_source_mappings(
        EventSourceArn=source_arn, FunctionName=function_name
    )
    items = resp.get("EventSourceMappings", [])
    return items[0]["UUID"] if items else None


# Mirrors the filter_criteria blocks on the aws_lambda_event_source_mapping
# resources in deploy/terraform/lambda.tf. Filters are OR-ed: writes always
# pass, and deletes pass only for CONFIG rows and the mapping row so the
# stream router can still invalidate its caches.
_FILTER_WRITES = {"eventName": ["INSERT", "MODIFY"]}
_FILTER_CACHED_ROW_DELETE = {
    "eventName": ["REMOVE"],
    "dynamodb": {"Keys": {"SK": {"S": ["CONFIG", "MAPPING"]}}},
}


def ensure_stream_mapping(
    stream_arn: str, function_name: str, *, allow_cached_row_delete: bool = False
) -> None:
    lam = _client("lambda")
    existing = _find_mapping(lam, stream_arn, function_name)
    if existing:
        print(f"  [esm] mapping {stream_arn} -> {function_name} already exists")
        return
    patterns: list[dict[str, Any]] = [_FILTER_WRITES]
    if allow_cached_row_delete:
        patterns.append(_FILTER_CACHED_ROW_DELETE)
    lam.create_event_source_mapping(
        EventSourceArn=stream_arn,
        FunctionName=function_name,
        StartingPosition="LATEST",
        BatchSize=10,
        FunctionResponseTypes=["ReportBatchItemFailures"],
        FilterCriteria={"Filters": [{"Pattern": json.dumps(p)} for p in patterns]},
    )
    print(f"  [esm] created mapping {stream_arn} -> {function_name}")


def ensure_sqs_mapping(queue_arn: str, function_name: str) -> None:
    lam = _client("lambda")
    existing = _find_mapping(lam, queue_arn, function_name)
    if existing:
        print(f"  [esm] mapping {queue_arn} -> {function_name} already exists")
        return
    lam.create_event_source_mapping(
        EventSourceArn=queue_arn,
        FunctionName=function_name,
        BatchSize=1,
        FunctionResponseTypes=["ReportBatchItemFailures"],
    )
    print(f"  [esm] created mapping {queue_arn} -> {function_name}")


def delete_all_mappings() -> None:
    lam = _client("lambda")
    try:
        paginator = lam.get_paginator("list_event_source_mappings")
        pages = paginator.paginate()
    except ClientError:
        return
    try:
        for page in pages:
            for m in page.get("EventSourceMappings", []):
                fn = m.get("FunctionArn", "")
                if PREFIX in fn:
                    try:
                        lam.delete_event_source_mapping(UUID=m["UUID"])
                        print(f"  [esm] deleted {m['UUID']}")
                    except ClientError:
                        pass
    except ClientError:
        return


# ---------------------------------------------------------------------------
# Step Functions
# ---------------------------------------------------------------------------


def _render_state_machine(orch_arn: str, sla_arn: str) -> str:
    tmpl = STATE_MACHINE_FILE.read_text()
    replacements = {
        "${orchestrator_arn}": orch_arn,
        "${sla_monitor_arn}": sla_arn,
        "${sfn_timeout_seconds}": SFN_TIMEOUT_SECONDS,
        "${trigger_max_attempts}": "3",
    }
    for key, value in replacements.items():
        tmpl = tmpl.replace(key, value)
    return tmpl


def ensure_state_machine(orch_arn: str, sla_arn: str) -> str:
    sfn = _client("stepfunctions")
    definition = _render_state_machine(orch_arn, sla_arn)
    # Validate JSON early
    json.loads(definition)

    arn = f"arn:aws:states:{REGION}:{DUMMY_ACCOUNT_ID}:stateMachine:{STATE_MACHINE_NAME}"
    try:
        sfn.describe_state_machine(stateMachineArn=arn)
        sfn.update_state_machine(
            stateMachineArn=arn,
            definition=definition,
            roleArn=SFN_ROLE_ARN,
        )
        print(f"  [sfn] updated {STATE_MACHINE_NAME}")
        return arn
    except ClientError as e:
        if e.response["Error"]["Code"] != "StateMachineDoesNotExist":
            raise
    resp = sfn.create_state_machine(
        name=STATE_MACHINE_NAME,
        definition=definition,
        roleArn=SFN_ROLE_ARN,
        type="STANDARD",
    )
    print(f"  [sfn] created {STATE_MACHINE_NAME}")
    return resp["stateMachineArn"]


def delete_state_machine() -> None:
    sfn = _client("stepfunctions")
    arn = f"arn:aws:states:{REGION}:{DUMMY_ACCOUNT_ID}:stateMachine:{STATE_MACHINE_NAME}"
    try:
        sfn.delete_state_machine(stateMachineArn=arn)
        print(f"  [sfn] deleted {STATE_MACHINE_NAME}")
    except ClientError as e:
        if e.response["Error"]["Code"] in (
            "StateMachineDoesNotExist",
            "ResourceNotFoundException",
        ):
            return
        raise


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def cmd_deploy(e2e: bool = False) -> None:
    print(f"==> Deploying Interlock to LocalStack at {ENDPOINT_URL}" + (" (e2e)" if e2e else ""))
    print(f"==> Environment prefix: {PREFIX}")
    print(f"==> Lambda architecture: {detect_lambda_architecture()}")
    print(f"==> Lambda AWS_ENDPOINT_URL: {LAMBDA_ENDPOINT_URL}")

    print("--> IAM roles")
    ensure_iam_roles()

    print("--> DynamoDB tables")
    stream_arns = ensure_tables()
    if e2e:
        ensure_schedules_table()

    print("--> SQS queue")
    alert_queue_url, alert_queue_arn = ensure_alert_queue()

    print("--> EventBridge bus")
    ensure_event_bus()

    # Lambdas need to be created before Step Functions (SFN references their
    # ARNs) but we also need SFN's ARN for the STATE_MACHINE_ARN env var of
    # the Lambdas that start executions. We break the cycle by creating
    # Lambdas first with a computed SFN ARN (deterministic from name).
    predicted_sfn_arn = (
        f"arn:aws:states:{REGION}:{DUMMY_ACCOUNT_ID}:stateMachine:{STATE_MACHINE_NAME}"
    )

    print("--> Lambda functions")
    lambda_arns = ensure_lambdas(
        sfn_arn=predicted_sfn_arn, alert_queue_url=alert_queue_url, e2e=e2e
    )

    print("--> Step Functions state machine")
    sfn_arn = ensure_state_machine(
        orch_arn=lambda_arns["orchestrator"],
        sla_arn=lambda_arns["sla-monitor"],
    )
    # In case the predicted ARN differs, update the env of the Lambdas that
    # start executions (first runs and reruns, failure retries, reconciler).
    if sfn_arn != predicted_sfn_arn:
        lam = _client("lambda")
        for handler in ("stream-router", "orchestrator", "watchdog"):
            lam.update_function_configuration(
                FunctionName=f"{PREFIX}-{handler}",
                Environment={"Variables": _lambda_env(handler, sfn_arn, e2e=e2e)},
            )

    print("--> EventBridge rules")
    ensure_event_rule_to_sink(lambda_arns["event-sink"])
    # The e2e harness reads alerts from a capture queue the dispatcher does not consume.
    capture_arn = ensure_queue(ALERT_CAPTURE_QUEUE_NAME, {})[1] if e2e else None
    ensure_event_rule_to_alerts(alert_queue_arn, capture_arn)
    if e2e:  # the e2e harness reads what SNS delivers
        ensure_sns_routing()
    else:  # the e2e harness invokes the watchdog itself
        ensure_watchdog_schedule(lambda_arns["watchdog"])

    print("--> event-sink failure destination")
    ensure_event_sink_failure_destination()

    print("--> Event source mappings")
    ensure_stream_mapping(
        stream_arns[TABLE_CONTROL], f"{PREFIX}-stream-router", allow_cached_row_delete=True
    )
    ensure_stream_mapping(stream_arns[TABLE_JOBLOG], f"{PREFIX}-stream-router")
    ensure_sqs_mapping(alert_queue_arn, f"{PREFIX}-alert-dispatcher")

    print("==> Deploy complete")


def cmd_teardown() -> None:
    print(f"==> Tearing down Interlock stack at {ENDPOINT_URL}")
    delete_all_mappings()
    delete_state_machine()
    delete_event_resources()
    delete_lambdas()
    delete_queues()
    delete_tables()
    delete_iam_roles()
    # Last: it fails on a LocalStack without the sns service.
    delete_sns_routing()
    print("==> Teardown complete")


def cmd_smoke() -> None:
    print(f"==> Smoke test against {ENDPOINT_URL}")

    # 1. 6 Lambdas present
    lam = _client("lambda")
    functions = lam.list_functions().get("Functions", [])
    interlock_fns = sorted(f["FunctionName"] for f in functions if PREFIX in f["FunctionName"])
    print(f"  [lambda] found {len(interlock_fns)} interlock functions: {interlock_fns}")
    expected_fns = sorted(f"{PREFIX}-{h}" for h in LAMBDA_HANDLERS)
    if interlock_fns != expected_fns:
        print(f"  FAIL: expected {expected_fns}, got {interlock_fns}")
        sys.exit(1)

    # 2. 4 DynamoDB tables present (the e2e schedules table is not counted)
    ddb = _client("dynamodb")
    tables = ddb.list_tables().get("TableNames", [])
    interlock_tables = sorted(t for t in tables if PREFIX in t and t != TABLE_SCHEDULES)
    expected_tables = sorted([TABLE_CONTROL, TABLE_JOBLOG, TABLE_EVENTS, TABLE_RERUN])
    print(f"  [ddb] found {len(interlock_tables)} tables: {interlock_tables}")
    if interlock_tables != expected_tables:
        print(f"  FAIL: expected {expected_tables}, got {interlock_tables}")
        sys.exit(1)

    # 3. A Lambda has AWS_ENDPOINT_URL set
    probe = f"{PREFIX}-stream-router"
    desc = lam.get_function(FunctionName=probe)
    env = desc["Configuration"].get("Environment", {}).get("Variables", {})
    if "AWS_ENDPOINT_URL" not in env:
        print(f"  FAIL: {probe} is missing AWS_ENDPOINT_URL env var")
        sys.exit(1)
    print(f"  [lambda] {probe} AWS_ENDPOINT_URL={env['AWS_ENDPOINT_URL']}")

    # 4. A Lambda really runs: LocalStack can start its container and the
    # function reaches LocalStack's DynamoDB. The watchdog ignores its event,
    # and its schedule rule runs it every minute anyway, so this extra pass
    # does nothing a scheduled one would not.
    invoke_watchdog()

    print("==> Smoke test PASSED")


# The first invoke starts the function's container, which can be slow, so the
# read timeout is longer than boto3's default 60 s. One attempt only: a
# retried invoke would run the watchdog twice.
SMOKE_INVOKE_TIMEOUT_SECONDS = 300
SMOKE_WATCHDOG_EVENT = {"source": "aws.events", "detail-type": "Scheduled Event", "detail": {}}


def invoke_watchdog() -> None:
    """Invoke the watchdog synchronously and exit 1 if it does not succeed."""
    fn_name = f"{PREFIX}-watchdog"
    lam = _client("lambda", read_timeout=SMOKE_INVOKE_TIMEOUT_SECONDS, max_attempts=1)
    print(f"  [lambda] invoking {fn_name} (the first run starts its container)")
    try:
        resp = lam.invoke(
            FunctionName=fn_name,
            InvocationType="RequestResponse",
            Payload=json.dumps(SMOKE_WATCHDOG_EVENT).encode(),
        )
        payload = resp["Payload"].read().decode(errors="replace")
    except (ClientError, BotoCoreError) as e:
        print(f"  FAIL: invoking {fn_name} failed: {e}")
        print("  A function in state Failed usually means LocalStack has no Docker socket"
              " to start Lambda containers; see deploy/localstack/README.md")
        sys.exit(1)
    if resp.get("FunctionError"):
        print(f"  FAIL: {fn_name} returned a function error ({resp['FunctionError']}): {payload}")
        sys.exit(1)
    print(f"  [lambda] invoked {fn_name}: status {resp.get('StatusCode')}, no function error")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)
    deploy = sub.add_parser("deploy", help="create all resources (idempotent)")
    deploy.add_argument(
        "--e2e", action="store_true", help="wire the stack for the e2e harness"
    )
    sub.add_parser("teardown", help="delete all resources")
    sub.add_parser("smoke", help="check what was deployed and invoke the watchdog")
    return parser.parse_args(argv)


def main() -> None:
    args = parse_args()
    if args.command == "deploy":
        cmd_deploy(e2e=args.e2e)
    elif args.command == "teardown":
        cmd_teardown()
    else:
        cmd_smoke()


if __name__ == "__main__":
    main()
