"""Unit tests for deploy.py. No network or LocalStack: every AWS client is mocked.

Run from deploy/localstack:
    python -m unittest -v test_deploy
"""
from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from botocore.exceptions import ClientError, EndpointConnectionError, ReadTimeoutError

import deploy

SFN_ARN = f"arn:aws:states:{deploy.REGION}:{deploy.DUMMY_ACCOUNT_ID}:stateMachine:{deploy.STATE_MACHINE_NAME}"
SCHEDULER_VARS = ("SLA_MONITOR_ARN", "SCHEDULER_ROLE_ARN", "SCHEDULER_GROUP_NAME")
# Only the watchdog creates SLA schedules, so only it names their DLQ.
SLA_SCHEDULE_DLQ_ARN = f"arn:aws:sqs:{deploy.REGION}:{deploy.DUMMY_ACCOUNT_ID}:{deploy.PREFIX}-sla-schedule-dlq"
CLOCK_URL = f"{deploy.E2E_MOCK_URL}/clock"


class LambdaEnvTest(unittest.TestCase):
    def test_lambda_env_default_unchanged(self) -> None:
        for handler in deploy.LAMBDA_HANDLERS:
            with self.subTest(handler=handler):
                env = deploy._lambda_env(handler, SFN_ARN)
                self.assertEqual([k for k in env if k.startswith("E2E_")], [])
                self.assertNotIn("JOB_CHECK_INTERVAL_SECONDS", env)
                self.assertNotIn("RETRY_DELAY_MAX_SECONDS", env)
        self.assertEqual(deploy._lambda_env("sla-monitor", SFN_ARN)["SKIP_SCHEDULER"], "true")
        watchdog = deploy._lambda_env("watchdog", SFN_ARN)
        self.assertEqual([v for v in SCHEDULER_VARS if v in watchdog], [])
        # envcheck requires it for the watchdog, which must boot outside e2e too.
        self.assertEqual(watchdog["SLA_SCHEDULE_DLQ_ARN"], SLA_SCHEDULE_DLQ_ARN)
        self.assertNotIn("SLA_SCHEDULE_DLQ_ARN", deploy._lambda_env("sla-monitor", SFN_ARN))

    def test_lambda_env_scheduler_skipped_outside_e2e(self) -> None:
        # LocalStack Community has no EventBridge Scheduler, so both Lambdas
        # that create schedules must skip it; e2e records them in a table.
        for handler in ("sla-monitor", "watchdog"):
            with self.subTest(handler=handler):
                self.assertEqual(deploy._lambda_env(handler, SFN_ARN)["SKIP_SCHEDULER"], "true")
                self.assertNotIn("SKIP_SCHEDULER", deploy._lambda_env(handler, SFN_ARN, e2e=True))
        for handler in ("stream-router", "orchestrator", "event-sink", "alert-dispatcher"):
            with self.subTest(handler=handler):
                self.assertNotIn("SKIP_SCHEDULER", deploy._lambda_env(handler, SFN_ARN))

    def test_lambda_env_e2e_sets_hooks(self) -> None:
        for handler in deploy.LAMBDA_HANDLERS:
            with self.subTest(handler=handler):
                env = deploy._lambda_env(handler, SFN_ARN, e2e=True)
                self.assertEqual(env["E2E_CLOCK_URL"], CLOCK_URL)
                self.assertEqual(env["E2E_SCHEDULE_TABLE"], deploy.TABLE_SCHEDULES)
                self.assertEqual(env["JOB_CHECK_INTERVAL_SECONDS"], "5")
                self.assertEqual(env["RETRY_DELAY_MAX_SECONDS"], "5")
                self.assertNotIn("SKIP_SCHEDULER", env)

    def test_lambda_env_alert_queue_url(self) -> None:
        for handler in deploy.LAMBDA_HANDLERS:
            for e2e in (False, True):
                with self.subTest(handler=handler, e2e=e2e):
                    env = deploy._lambda_env(handler, SFN_ARN, alert_queue_url="queue-url", e2e=e2e)
                    want = "queue-url" if handler == "alert-dispatcher" else None
                    self.assertEqual(env.get("ALERT_QUEUE_URL"), want)

    def test_lambda_env_slack(self) -> None:
        # Outside e2e: logging-only mode, as the Terraform defaults. Under e2e: a
        # dummy token and the mock's Slack API, for the dispatcher only.
        plain = deploy._lambda_env("alert-dispatcher", SFN_ARN)
        self.assertEqual([plain[k] for k in ("SLACK_BOT_TOKEN", "SLACK_CHANNEL_ID", "SLACK_SECRET_ARN")], ["", "", ""])
        self.assertNotIn("E2E_SLACK_URL", plain)
        env = deploy._lambda_env("alert-dispatcher", SFN_ARN, e2e=True)
        self.assertEqual([env[k] for k in ("SLACK_BOT_TOKEN", "SLACK_CHANNEL_ID", "SLACK_SECRET_ARN", "E2E_SLACK_URL")],
                         ["xoxb-e2e-dummy", "C0E2EALERTS", "", f"{deploy.E2E_MOCK_URL}/slack/api"])
        # An e2e dispatcher waits at most 2 s between tries of a refused post.
        self.assertEqual(env["E2E_ALERT_RETRY_MAX_SECONDS"], "2")
        for handler in (h for h in deploy.LAMBDA_HANDLERS if h != "alert-dispatcher"):
            env = deploy._lambda_env(handler, SFN_ARN, e2e=True)
            self.assertEqual([k for k in env if "SLACK" in k or k.startswith("E2E_ALERT")], [], handler)

    def test_lambda_env_e2e_scheduler_env(self) -> None:
        for handler in ("watchdog", "sla-monitor"):
            with self.subTest(handler=handler):
                env = deploy._lambda_env(handler, SFN_ARN, e2e=True)
                for var in SCHEDULER_VARS:
                    self.assertTrue(env.get(var), f"{handler} missing {var}")
        self.assertEqual(deploy._lambda_env("watchdog", SFN_ARN, e2e=True)["SLA_SCHEDULE_DLQ_ARN"], SLA_SCHEDULE_DLQ_ARN)
        self.assertNotIn("SLA_SCHEDULE_DLQ_ARN", deploy._lambda_env("sla-monitor", SFN_ARN, e2e=True))


class ParseArgsTest(unittest.TestCase):
    def test_parse_args(self) -> None:
        self.assertFalse(deploy.parse_args(["deploy"]).e2e)
        self.assertTrue(deploy.parse_args(["deploy", "--e2e"]).e2e)
        self.assertEqual(deploy.parse_args(["teardown"]).command, "teardown")
        self.assertEqual(deploy.parse_args(["smoke"]).command, "smoke")
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as cm:
            deploy.parse_args(["bogus"])
        self.assertNotEqual(cm.exception.code, 0)


class CmdDeployTest(unittest.TestCase):
    def _run_deploy(
        self, e2e: bool, sfn_arn: str = SFN_ARN
    ) -> tuple[dict[str, mock.MagicMock], mock.MagicMock]:
        client = mock.MagicMock()
        stubs = {
            "ensure_iam_roles": None,
            "ensure_schedules_table": None,
            "ensure_tables": {deploy.TABLE_CONTROL: "ctl-stream", deploy.TABLE_JOBLOG: "log-stream"},
            "ensure_alert_queue": ("queue-url", "queue-arn"),
            "ensure_event_bus": "bus-arn",
            "ensure_lambdas": {h: f"arn-{h}" for h in deploy.LAMBDA_HANDLERS},
            "ensure_state_machine": sfn_arn,
            "ensure_event_rule_to_sink": None,
            "ensure_event_rule_to_alerts": None,
            "ensure_watchdog_schedule": None,
            "ensure_stream_mapping": None,
            "ensure_sqs_mapping": None,
            "ensure_sns_routing": None,
            "ensure_event_sink_failure_destination": None,
            "ensure_queue": ("capture-url", "capture-arn"),
        }
        mocks: dict[str, mock.MagicMock] = {}
        with contextlib.ExitStack() as stack:
            for name, ret in stubs.items():
                mocks[name] = stack.enter_context(
                    mock.patch.object(deploy, name, return_value=ret)
                )
            stack.enter_context(mock.patch.object(deploy, "_client", return_value=client))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            deploy.cmd_deploy(e2e=e2e)
        return mocks, client

    def test_deploy_wiring_in_both_modes(self) -> None:
        mocks, _ = self._run_deploy(e2e=True)
        mocks["ensure_watchdog_schedule"].assert_not_called()
        mocks["ensure_sqs_mapping"].assert_called_once_with("queue-arn", f"{deploy.PREFIX}-alert-dispatcher")
        mocks["ensure_queue"].assert_called_once_with(deploy.ALERT_CAPTURE_QUEUE_NAME, {})
        mocks["ensure_event_rule_to_alerts"].assert_called_once_with("queue-arn", "capture-arn")
        mocks["ensure_schedules_table"].assert_called_once_with()
        mocks["ensure_sns_routing"].assert_called_once_with()
        mocks["ensure_event_sink_failure_destination"].assert_called_once_with()
        mocks["ensure_lambdas"].assert_called_once_with(
            sfn_arn=SFN_ARN, alert_queue_url="queue-url", e2e=True
        )

        mocks, _ = self._run_deploy(e2e=False)
        mocks["ensure_watchdog_schedule"].assert_called_once()
        mocks["ensure_sqs_mapping"].assert_called_once()
        mocks["ensure_queue"].assert_not_called()
        mocks["ensure_event_rule_to_alerts"].assert_called_once_with("queue-arn", None)
        mocks["ensure_schedules_table"].assert_not_called()
        mocks["ensure_sns_routing"].assert_not_called()
        mocks["ensure_event_sink_failure_destination"].assert_called_once_with()
        mocks["ensure_lambdas"].assert_called_once_with(
            sfn_arn=SFN_ARN, alert_queue_url="queue-url", e2e=False
        )

    def test_deploy_e2e_sfn_starters_env_update_keeps_hooks(self) -> None:
        _, client = self._run_deploy(e2e=True, sfn_arn="arn:other")
        calls = client.update_function_configuration.call_args_list
        updated = {c.kwargs["FunctionName"]: c.kwargs["Environment"]["Variables"] for c in calls}
        want = sorted(f"{deploy.PREFIX}-{h}" for h in ("orchestrator", "stream-router", "watchdog"))
        self.assertEqual(len(calls), 3)
        self.assertEqual(sorted(updated), want)
        for name, env in updated.items():
            with self.subTest(function=name):
                self.assertEqual(env["STATE_MACHINE_ARN"], "arn:other")
                self.assertEqual(env["E2E_CLOCK_URL"], CLOCK_URL)
        orch = updated[f"{deploy.PREFIX}-orchestrator"]
        self.assertEqual(orch["DISABLE_SSRF_PROTECTION"], "true")
        watchdog = updated[f"{deploy.PREFIX}-watchdog"]
        for var in (*SCHEDULER_VARS, "SLA_SCHEDULE_DLQ_ARN", "E2E_SCHEDULE_TABLE"):
            self.assertTrue(watchdog.get(var), f"watchdog lost {var}")

    def test_ensure_lambdas_e2e_forwards_hooks(self) -> None:
        client = mock.MagicMock()
        client.create_function.return_value = {"FunctionArn": "arn"}
        with tempfile.TemporaryDirectory() as dist, contextlib.ExitStack() as stack:
            for h in deploy.LAMBDA_HANDLERS:
                (Path(dist) / f"{h}.zip").touch()
            stack.enter_context(mock.patch.object(deploy, "DIST_DIR", Path(dist)))
            stack.enter_context(mock.patch.object(deploy, "_client", return_value=client))
            stack.enter_context(mock.patch.object(deploy, "_zip_bytes", return_value=b""))
            stack.enter_context(mock.patch.object(deploy.time, "sleep"))
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            deploy.ensure_lambdas(SFN_ARN, alert_queue_url="queue-url", e2e=True)
        calls = client.create_function.call_args_list
        self.assertEqual(len(calls), len(deploy.LAMBDA_HANDLERS))
        for c in calls:
            env = c.kwargs["Environment"]["Variables"]
            with self.subTest(function=c.kwargs["FunctionName"]):
                self.assertEqual(env["E2E_CLOCK_URL"], CLOCK_URL)
                self.assertEqual(env["E2E_SCHEDULE_TABLE"], deploy.TABLE_SCHEDULES)
        dispatcher = next(c for c in calls if c.kwargs["FunctionName"].endswith("alert-dispatcher"))
        self.assertEqual(dispatcher.kwargs["Environment"]["Variables"]["ALERT_QUEUE_URL"], "queue-url")


class StreamMappingTest(unittest.TestCase):
    WRITES = {"eventName": ["INSERT", "MODIFY"]}
    CACHED_ROW_DELETES = {
        "eventName": ["REMOVE"],
        "dynamodb": {"Keys": {"SK": {"S": ["CONFIG", "MAPPING"]}}},
    }

    def _patterns(self, **kwargs: bool) -> list[dict]:
        client = mock.MagicMock()
        client.list_event_source_mappings.return_value = {"EventSourceMappings": []}
        with mock.patch.object(deploy, "_client", return_value=client), \
                contextlib.redirect_stdout(io.StringIO()):
            deploy.ensure_stream_mapping("stream-arn", "fn", **kwargs)
        filters = client.create_event_source_mapping.call_args.kwargs["FilterCriteria"]["Filters"]
        return [json.loads(f["Pattern"]) for f in filters]

    def test_cached_row_deletes_pass(self) -> None:
        self.assertEqual(self._patterns(allow_cached_row_delete=True), [self.WRITES, self.CACHED_ROW_DELETES])
        self.assertEqual(self._patterns(), [self.WRITES])

    def test_deploy_passes_deletes_on_the_control_stream_only(self) -> None:
        mocks, _ = CmdDeployTest()._run_deploy(e2e=True)
        self.assertEqual(mocks["ensure_stream_mapping"].call_args_list, [
            mock.call("ctl-stream", f"{deploy.PREFIX}-stream-router", allow_cached_row_delete=True),
            mock.call("log-stream", f"{deploy.PREFIX}-stream-router"),
        ])


class TableSpecTest(unittest.TestCase):
    def test_control_table_has_the_live_index(self) -> None:
        spec = deploy._table_spec(deploy.TABLE_CONTROL)
        self.assertIn({"AttributeName": "live", "AttributeType": "S"}, spec["AttributeDefinitions"])
        self.assertEqual(spec["GlobalSecondaryIndexes"], [{
            "IndexName": "live",
            "KeySchema": [{"AttributeName": "live", "KeyType": "HASH"}],
            "Projection": {"ProjectionType": "ALL"},
        }])
        self.assertEqual(spec["StreamSpecification"], {"StreamEnabled": True, "StreamViewType": "NEW_IMAGE"})

    def test_other_tables_have_no_live_index(self) -> None:
        for name in (deploy.TABLE_JOBLOG, deploy.TABLE_RERUN):
            self.assertNotIn("GlobalSecondaryIndexes", deploy._table_spec(name))


class AlertQueueTest(unittest.TestCase):
    def test_alert_queue_redrives_to_its_dlq(self) -> None:
        # As alerting.tf: the DLQ keeps 14 days; the queue keeps 1 day, hides
        # a message for 180 s and moves it to the DLQ after 10 receives. An
        # existing queue gets the same attributes.
        dlq, queue = deploy.ALERT_DLQ_NAME, deploy.ALERT_QUEUE_NAME
        for exists in (False, True):
            with self.subTest(exists=exists):
                client = mock.MagicMock()
                if exists:
                    client.create_queue.side_effect = ClientError({"Error": {"Code": "QueueAlreadyExists"}}, "CreateQueue")
                else:
                    client.create_queue.side_effect = lambda QueueName, Attributes: {"QueueUrl": f"url:{QueueName}"}
                client.get_queue_url.side_effect = lambda QueueName: {"QueueUrl": f"url:{QueueName}"}
                client.get_queue_attributes.side_effect = lambda QueueUrl, AttributeNames: {
                    "Attributes": {"QueueArn": f"arn:{QueueUrl.removeprefix('url:')}"}}
                with mock.patch.object(deploy, "_client", return_value=client), \
                        contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(deploy.ensure_alert_queue(), (f"url:{queue}", f"arn:{queue}"))
                self.assertEqual(dlq, f"{deploy.PREFIX}-alert-dlq")
                want = [(dlq, {"MessageRetentionPeriod": "1209600"}), (queue, {
                    "MessageRetentionPeriod": "86400", "VisibilityTimeout": "180",
                    "RedrivePolicy": json.dumps({"deadLetterTargetArn": f"arn:{dlq}", "maxReceiveCount": 10}),
                })]
                self.assertEqual(client.set_queue_attributes.call_args_list,
                                 [mock.call(QueueUrl=f"url:{name}", Attributes=attrs) for name, attrs in want])
                if not exists:  # the DLQ created first, each with the attributes then set
                    self.assertEqual(client.create_queue.call_args_list, [mock.call(QueueName=n, Attributes=a) for n, a in want])

    def test_queue_without_attributes(self) -> None:
        # Real SQS refuses set_queue_attributes with an empty map.
        client = mock.MagicMock()
        client.create_queue.return_value = {"QueueUrl": "queue-url"}
        client.get_queue_attributes.return_value = {"Attributes": {"QueueArn": "queue-arn"}}
        with mock.patch.object(deploy, "_client", return_value=client), \
                contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(deploy.ensure_queue("q", {}), ("queue-url", "queue-arn"))
        client.set_queue_attributes.assert_not_called()

    def test_dispatcher_mapping_reports_item_failures(self) -> None:
        client = mock.MagicMock()
        client.list_event_source_mappings.return_value = {"EventSourceMappings": []}
        with mock.patch.object(deploy, "_client", return_value=client), \
                contextlib.redirect_stdout(io.StringIO()):
            deploy.ensure_sqs_mapping("queue-arn", f"{deploy.PREFIX}-alert-dispatcher")
        client.create_event_source_mapping.assert_called_once_with(
            EventSourceArn="queue-arn", FunctionName=f"{deploy.PREFIX}-alert-dispatcher",
            BatchSize=1, FunctionResponseTypes=["ReportBatchItemFailures"],
        )


class AlertRuleTest(unittest.TestCase):
    def test_capture_target_under_e2e(self) -> None:
        for capture, ids in ((None, ["alert-sqs"]), ("capture-arn", ["alert-sqs", "alert-capture"])):
            with self.subTest(capture=capture):
                client = mock.MagicMock()
                with mock.patch.object(deploy, "_client", return_value=client), \
                        contextlib.redirect_stdout(io.StringIO()):
                    deploy.ensure_event_rule_to_alerts("queue-arn", capture)
                targets = client.put_targets.call_args.kwargs["Targets"]
                self.assertEqual([(t["Id"], t["Arn"]) for t in targets], list(zip(ids, ["queue-arn", capture])))


def _dlq_client() -> mock.MagicMock:
    """A client whose queues have URL url:<name> and ARN dlq-arn."""
    client = mock.MagicMock()
    client.create_queue.side_effect = lambda QueueName, Attributes: {"QueueUrl": f"url:{QueueName}"}
    client.get_queue_url.side_effect = lambda QueueName: {"QueueUrl": f"url:{QueueName}"}
    client.get_queue_attributes.return_value = {"Attributes": {"QueueArn": "dlq-arn"}}
    return client


class EventSinkFailureDestinationTest(unittest.TestCase):
    DLQ = f"{deploy.PREFIX}-event-sink-dlq"

    def test_failed_events_go_to_the_dlq(self) -> None:
        # As lambda.tf: event_sink_dlq keeps 14 days, and the event invoke
        # config sends a failed event there, retries left at Lambda's default.
        client = _dlq_client()
        with mock.patch.object(deploy, "_client", return_value=client), \
                contextlib.redirect_stdout(io.StringIO()):
            deploy.ensure_event_sink_failure_destination()
        client.create_queue.assert_called_once_with(QueueName=self.DLQ, Attributes={"MessageRetentionPeriod": "1209600"})
        client.set_queue_attributes.assert_called_once_with(
            QueueUrl=f"url:{self.DLQ}", Attributes=deploy.DLQ_ATTRIBUTES
        )
        client.put_function_event_invoke_config.assert_called_once_with(
            FunctionName=f"{deploy.PREFIX}-event-sink",
            DestinationConfig={"OnFailure": {"Destination": "dlq-arn"}},
        )

    def test_teardown_deletes_the_queues(self) -> None:
        client = _dlq_client()
        with mock.patch.object(deploy, "_client", return_value=client), \
                contextlib.redirect_stdout(io.StringIO()):
            deploy.delete_queues()
        self.assertEqual(client.delete_queue.call_args_list, [
            mock.call(QueueUrl=f"url:{name}")
            for name in (
                deploy.ALERT_QUEUE_NAME, deploy.ALERT_DLQ_NAME, deploy.ALERT_CAPTURE_QUEUE_NAME, self.DLQ,
                f"{deploy.PREFIX}-event-sink-delivery-dlq",
            )
        ])


class EventSinkDeliveryTest(unittest.TestCase):
    def test_undelivered_events_go_to_the_delivery_queue(self) -> None:
        # As eventbridge.tf: the sink target gives up after an hour and sends
        # the event to a queue that keeps it 14 days.
        client = _dlq_client()
        with mock.patch.object(deploy, "_client", return_value=client), \
                contextlib.redirect_stdout(io.StringIO()):
            deploy.ensure_event_rule_to_sink("sink-arn")
        client.create_queue.assert_called_once_with(
            QueueName=f"{deploy.PREFIX}-event-sink-delivery-dlq", Attributes={"MessageRetentionPeriod": "1209600"}
        )
        self.assertEqual(client.put_targets.call_args.kwargs["Targets"], [{
            "Id": "event-sink-lambda",
            "Arn": "sink-arn",
            "DeadLetterConfig": {"Arn": "dlq-arn"},
            "RetryPolicy": {"MaximumEventAgeInSeconds": 3600, "MaximumRetryAttempts": 185},
        }])


class SnsRoutingTest(unittest.TestCase):
    LEVELS = ("critical", "high")

    @staticmethod
    def _queue_arn(name: str) -> str:
        return f"arn:aws:sqs:{deploy.REGION}:{deploy.DUMMY_ACCOUNT_ID}:{name}"

    def _clients(self) -> dict[str, mock.MagicMock]:
        clients = {name: mock.MagicMock() for name in ("events", "sns", "sqs")}
        sqs = clients["sqs"]
        sqs.create_queue.side_effect = lambda QueueName: {"QueueUrl": f"url:{QueueName}"}
        sqs.get_queue_url.side_effect = lambda QueueName: {"QueueUrl": f"url:{QueueName}"}
        sqs.get_queue_attributes.side_effect = lambda QueueUrl, AttributeNames: {
            "Attributes": {"QueueArn": self._queue_arn(QueueUrl.removeprefix("url:"))}
        }
        clients["sns"].create_topic.side_effect = lambda Name: {"TopicArn": f"topic-arn:{Name}"}
        return clients

    def _run(self, fn, clients: dict[str, mock.MagicMock]) -> None:
        with mock.patch.object(deploy, "_client", side_effect=lambda service, **_: clients[service]), \
                contextlib.redirect_stdout(io.StringIO()):
            fn()

    def test_each_topic_delivers_raw_to_its_own_queue(self) -> None:
        clients = self._clients()
        self._run(deploy.ensure_sns_routing, clients)
        topics = [f"{deploy.PREFIX}-alerts-{level}" for level in self.LEVELS]
        queues = [f"{deploy.PREFIX}-sns-capture-{level}" for level in self.LEVELS]
        self.assertEqual([c.kwargs["Name"] for c in clients["sns"].create_topic.call_args_list], topics)
        self.assertEqual(clients["sqs"].create_queue.call_args_list, [mock.call(QueueName=q) for q in queues])
        self.assertEqual(clients["sns"].subscribe.call_args_list, [
            mock.call(TopicArn=f"topic-arn:{topic}", Protocol="sqs", Endpoint=self._queue_arn(queue),
                      Attributes={"RawMessageDelivery": "true"})
            for topic, queue in zip(topics, queues)
        ])

    def test_rule_pattern_and_input_transformer(self) -> None:
        clients = self._clients()
        self._run(deploy.ensure_sns_routing, clients)
        rules = clients["events"].put_rule.call_args_list
        targets = clients["events"].put_targets.call_args_list
        self.assertEqual(len(rules), 2)
        self.assertEqual(len(targets), 2)
        for level, rule, target in zip(self.LEVELS, rules, targets):
            with self.subTest(level=level):
                name = f"{deploy.PREFIX}-sns-{level}"
                self.assertEqual(rule.kwargs["Name"], name)
                self.assertEqual(rule.kwargs["EventBusName"], deploy.EVENT_BUS_NAME)
                self.assertEqual(json.loads(rule.kwargs["EventPattern"]), {
                    "source": ["interlock"],
                    "detail-type": deploy.SNS_DETAIL_TYPES,
                    "detail": {"criticality": [level]},
                })
                self.assertEqual(target.kwargs, {
                    "Rule": name,
                    "EventBusName": deploy.EVENT_BUS_NAME,
                    "Targets": [{
                        "Id": "sns-0",
                        "Arn": f"topic-arn:{deploy.PREFIX}-alerts-{level}",
                        "InputTransformer": {
                            "InputPathsMap": {"summary": "$.detail.summary"},
                            "InputTemplate": '"<summary>"',
                        },
                    }],
                })

    def test_teardown_deletes_rules_topics_and_queues(self) -> None:
        clients = self._clients()
        clients["events"].list_targets_by_rule.return_value = {"Targets": [{"Id": "sns-0"}]}
        self._run(deploy.delete_event_resources, clients)
        deleted_rules = [c.kwargs["Name"] for c in clients["events"].delete_rule.call_args_list]
        for level in self.LEVELS:
            self.assertIn(f"{deploy.PREFIX}-sns-{level}", deleted_rules)

        self._run(deploy.delete_sns_routing, clients)
        self.assertEqual(clients["sns"].delete_topic.call_args_list, [
            mock.call(TopicArn=f"arn:aws:sns:{deploy.REGION}:{deploy.DUMMY_ACCOUNT_ID}:{deploy.PREFIX}-alerts-{level}")
            for level in self.LEVELS
        ])
        self.assertEqual(clients["sqs"].delete_queue.call_args_list, [
            mock.call(QueueUrl=f"url:{deploy.PREFIX}-sns-capture-{level}") for level in self.LEVELS
        ])

    def test_teardown_without_topics_or_capture_queues(self) -> None:
        clients = self._clients()
        clients["sns"].delete_topic.side_effect = ClientError({"Error": {"Code": "NotFound"}}, "DeleteTopic")
        clients["sqs"].get_queue_url.side_effect = ClientError(
            {"Error": {"Code": "AWS.SimpleQueueService.NonExistentQueue"}}, "GetQueueUrl"
        )
        self._run(deploy.delete_sns_routing, clients)
        clients["sqs"].delete_queue.assert_not_called()

    def test_cmd_teardown_deletes_sns_routing_last(self) -> None:
        # SNS goes last, so a LocalStack without the sns service still loses
        # everything else first; the SNS rules go earlier, with the bus.
        names = [n for n in dir(deploy) if n.startswith("delete_") and callable(getattr(deploy, n))]
        parent = mock.Mock()
        with contextlib.ExitStack() as stack:
            for n in names:
                parent.attach_mock(stack.enter_context(mock.patch.object(deploy, n)), n)
            stack.enter_context(contextlib.redirect_stdout(io.StringIO()))
            deploy.cmd_teardown()
        order = [c[0] for c in parent.mock_calls]
        self.assertEqual(order[-1], "delete_sns_routing")
        self.assertEqual(order.count("delete_sns_routing"), 1)
        self.assertLess(order.index("delete_event_resources"), order.index("delete_sns_routing"))
        self.assertEqual(order.count("delete_queues"), 1)


class AlertAllowlistTest(unittest.TestCase):
    def test_config_invalid_alerts(self) -> None:
        self.assertIn("CONFIG_INVALID", deploy.ALERT_DETAIL_TYPES)

    def test_reminders_alert_and_page(self) -> None:
        for detail_type in ("ALERT_REMINDER", "REMINDERS_STOPPED"):
            self.assertIn(detail_type, deploy.ALERT_DETAIL_TYPES)
            self.assertIn(detail_type, deploy.SNS_DETAIL_TYPES)


class CmdSmokeTest(unittest.TestCase):
    def _client(self) -> mock.MagicMock:
        client = mock.MagicMock()
        client.list_functions.return_value = {
            "Functions": [{"FunctionName": f"{deploy.PREFIX}-{h}"} for h in deploy.LAMBDA_HANDLERS]
        }
        client.list_tables.return_value = {"TableNames": [
            deploy.TABLE_CONTROL, deploy.TABLE_JOBLOG, deploy.TABLE_EVENTS,
            deploy.TABLE_RERUN, deploy.TABLE_SCHEDULES,
        ]}
        client.get_function.return_value = {
            "Configuration": {"Environment": {"Variables": {"AWS_ENDPOINT_URL": "x"}}}
        }
        client.invoke.return_value = {"StatusCode": 200, "Payload": io.BytesIO(b"null")}
        return client

    def _smoke(self, client: mock.MagicMock) -> tuple[str, mock.MagicMock]:
        out = io.StringIO()
        with mock.patch.object(deploy, "_client", return_value=client) as factory, \
                contextlib.redirect_stdout(out):
            deploy.cmd_smoke()  # exits 1 on a mismatch
        return out.getvalue(), factory

    def _smoke_fails(self, client: mock.MagicMock) -> str:
        out = io.StringIO()
        with mock.patch.object(deploy, "_client", return_value=client), \
                contextlib.redirect_stdout(out), self.assertRaises(SystemExit) as cm:
            deploy.cmd_smoke()
        self.assertEqual(cm.exception.code, 1)
        return out.getvalue()

    def test_smoke_ignores_schedules_table(self) -> None:
        self._smoke(self._client())

    def test_smoke_invokes_watchdog(self) -> None:
        client = self._client()
        out, factory = self._smoke(client)
        client.invoke.assert_called_once()
        kwargs = client.invoke.call_args.kwargs
        self.assertEqual(kwargs["FunctionName"], f"{deploy.PREFIX}-watchdog")
        self.assertEqual(kwargs.get("InvocationType", "RequestResponse"), "RequestResponse")
        # A long read timeout for a slow first container start, and no retry,
        # which would run the watchdog a second time.
        factory.assert_any_call(
            "lambda", read_timeout=deploy.SMOKE_INVOKE_TIMEOUT_SECONDS, max_attempts=1
        )
        self.assertIn("invoked", out)
        self.assertIn("PASSED", out)

    def test_smoke_fails_on_function_error(self) -> None:
        client = self._client()
        client.invoke.return_value = {
            "StatusCode": 200,
            "FunctionError": "Unhandled",
            "Payload": io.BytesIO(b'{"errorMessage": "boom"}'),
        }
        out = self._smoke_fails(client)
        self.assertIn("FAIL", out)
        self.assertIn("boom", out)
        self.assertNotIn("PASSED", out)

    def test_smoke_fails_when_invoke_errors(self) -> None:
        client = self._client()
        client.invoke.side_effect = ClientError(
            {"Error": {"Code": "ResourceConflictException", "Message": "state Failed"}}, "Invoke"
        )
        out = self._smoke_fails(client)
        self.assertIn("FAIL", out)
        self.assertIn("state Failed", out)
        self.assertNotIn("PASSED", out)

    def test_smoke_fails_when_endpoint_unreachable(self) -> None:
        client = self._client()
        client.invoke.side_effect = EndpointConnectionError(endpoint_url="http://localhost:4566")
        out = self._smoke_fails(client)
        self.assertIn("FAIL", out)
        self.assertIn("http://localhost:4566", out)
        self.assertNotIn("PASSED", out)

    def test_smoke_fails_when_payload_read_errors(self) -> None:
        client = self._client()
        payload = mock.MagicMock()
        payload.read.side_effect = ReadTimeoutError(endpoint_url="http://localhost:4566")
        client.invoke.return_value = {"StatusCode": 200, "Payload": payload}
        out = self._smoke_fails(client)
        self.assertIn("FAIL", out)
        self.assertIn("Read timeout", out)
        self.assertNotIn("PASSED", out)


if __name__ == "__main__":
    unittest.main()
