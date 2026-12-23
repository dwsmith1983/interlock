# Problem events go to the SNS topics given for their criticality, one rule per
# level with a topic. CloudWatch alarms notify the critical topics, through a
# component's composite alarm or alone.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

run "level_rules_send_problems_to_their_topics" {
  command = plan

  variables {
    alert_sns_topic_arns = {
      critical = ["arn:aws:sns:eu-west-1:123456789012:pager", "arn:aws:sns:eu-west-1:123456789012:phone"]
      high     = ["arn:aws:sns:eu-west-1:123456789012:email"]
    }
  }

  assert {
    condition     = keys(aws_cloudwatch_event_rule.sns_level) == ["critical", "high"]
    error_message = "There must be one rule for each level with a topic, and none for the others."
  }

  assert {
    condition = alltrue([
      for level, r in aws_cloudwatch_event_rule.sns_level :
      r.event_bus_name == "test-interlock-events" &&
      jsondecode(r.event_pattern).source == ["interlock"] &&
      jsondecode(r.event_pattern).detail.criticality == [level]
    ])
    error_message = "Each level rule must match interlock events of its own level on the interlock bus."
  }

  # Without the type filter JOB_COMPLETED and the other routine events page.
  assert {
    condition = jsondecode(aws_cloudwatch_event_rule.sns_level["critical"].event_pattern)["detail-type"] == [
      "JOB_FAILED", "JOB_CANCELLED", "JOB_OUTCOME_UNKNOWN", "INFRA_FAILURE", "SFN_TIMEOUT", "POST_RUN_FAILED", "RETRY_EXHAUSTED",
      "VALIDATION_EXHAUSTED", "SCHEDULE_MISSED", "IRREGULAR_SCHEDULE_MISSED", "SENSOR_DEADLINE_EXPIRED",
      "SLA_BREACH", "RELATIVE_SLA_BREACH", "MANUAL_RERUN_REQUIRED", "CONFIG_INVALID", "SENSOR_INVALID", "WATCHDOG_DEGRADED",
      "ALERT_REMINDER", "REMINDERS_STOPPED",
    ]
    error_message = "The level rules must match exactly the problem types."
  }

  assert {
    condition     = contains(jsondecode(aws_cloudwatch_event_rule.alert_events.event_pattern)["detail-type"], "JOB_RUNNING_LONG")
    error_message = "JOB_RUNNING_LONG must go to Slack (and, by the list above, not to SNS)."
  }

  # Only the unreadable RUN# row's WATCHDOG_DEGRADED goes to Slack, through a rule of its own.
  assert {
    condition = (
      !contains(jsondecode(aws_cloudwatch_event_rule.alert_events.event_pattern)["detail-type"], "WATCHDOG_DEGRADED") &&
      aws_cloudwatch_event_rule.alert_bad_run_row.name == "test-interlock-alert-bad-run-row" &&
      aws_cloudwatch_event_rule.alert_bad_run_row.event_bus_name == "test-interlock-events" &&
      jsonencode(jsondecode(aws_cloudwatch_event_rule.alert_bad_run_row.event_pattern)) == jsonencode({
        detail = { detail = { kind = ["bad-run-row"] } }, detail-type = ["WATCHDOG_DEGRADED"], source = ["interlock"]
      }) &&
      aws_cloudwatch_event_target.alert_bad_run_row_sqs.rule == "test-interlock-alert-bad-run-row" &&
      aws_cloudwatch_event_target.alert_bad_run_row_sqs.event_bus_name == "test-interlock-events"
    )
    error_message = "WATCHDOG_DEGRADED must go to the alert queue only with kind bad-run-row, by its own rule."
  }

  # Keyed by position: a topic created in the same apply has no ARN at plan.
  assert {
    condition = (
      keys(aws_cloudwatch_event_target.sns) == ["critical/0", "critical/1", "high/0"] &&
      { for k, t in aws_cloudwatch_event_target.sns : k => "${t.rule}=${t.target_id}=${t.arn}" } == {
        "critical/0" = "test-interlock-sns-critical=sns-0=arn:aws:sns:eu-west-1:123456789012:pager"
        "critical/1" = "test-interlock-sns-critical=sns-1=arn:aws:sns:eu-west-1:123456789012:phone"
        "high/0"     = "test-interlock-sns-high=sns-0=arn:aws:sns:eu-west-1:123456789012:email"
      }
    )
    error_message = "Each topic must be a target of its level's rule, keyed and named by its position."
  }

  assert {
    condition = alltrue([
      for t in values(aws_cloudwatch_event_target.sns) :
      t.event_bus_name == "test-interlock-events" &&
      t.input_transformer[0].input_paths == tomap({ summary = "$.detail.summary" }) &&
      t.input_transformer[0].input_template == "\"<summary>\""
    ])
    error_message = "Each topic target must send the event's summary as the message."
  }

  # A topic policy that refuses EventBridge drops the page silently otherwise.
  assert {
    condition = alltrue([
      for level in ["critical", "high"] :
      aws_cloudwatch_metric_alarm.alert_rule_failed_invocations["sns_${level}"].metric_name == "FailedInvocations" &&
      aws_cloudwatch_metric_alarm.alert_rule_failed_invocations["sns_${level}"].dimensions == tomap({
        EventBusName = "test-interlock-events"
        RuleName     = "test-interlock-sns-${level}"
      })
    ])
    error_message = "Each level rule must have a FailedInvocations alarm."
  }

  assert {
    condition = alltrue([
      for a in concat(
        values(aws_cloudwatch_composite_alarm.component),
        values(aws_cloudwatch_metric_alarm.dlq_messages),
        [
          aws_cloudwatch_metric_alarm.lambda_errors["sla_monitor"],
          aws_cloudwatch_metric_alarm.lambda_errors["event_sink"],
        ],
      ) :
      a.alarm_actions == toset(var.alert_sns_topic_arns["critical"]) && try(length(a.ok_actions), 0) == 0
    ])
    error_message = "The composites and the alarms that notify alone must notify the critical topics on ALARM and nothing on OK."
  }
}

run "alarms_notify_nothing_without_critical_topics" {
  command = plan

  variables {
    alert_sns_topic_arns = {
      high = ["arn:aws:sns:eu-west-1:123456789012:email"]
    }
  }

  assert {
    condition = alltrue([
      for a in concat(
        values(aws_cloudwatch_composite_alarm.component),
        values(aws_cloudwatch_metric_alarm.lambda_errors),
        values(aws_cloudwatch_metric_alarm.dlq_messages),
        values(aws_cloudwatch_metric_alarm.alert_rule_failed_invocations),
        [
          aws_cloudwatch_metric_alarm.sfn_failures,
          aws_cloudwatch_metric_alarm.stream_iterator_age,
          aws_cloudwatch_metric_alarm.watchdog_heartbeat,
        ],
      ) :
      try(length(a.alarm_actions), 0) == 0 && try(length(a.ok_actions), 0) == 0
    ])
    error_message = "With no critical topics the alarms must have no actions."
  }
}

run "empty_level_gets_no_rule" {
  command = plan

  variables {
    alert_sns_topic_arns = {
      critical = ["arn:aws:sns:eu-west-1:123456789012:pager"]
      low      = []
    }
  }

  assert {
    condition     = keys(aws_cloudwatch_event_rule.sns_level) == ["critical"] && keys(aws_cloudwatch_event_target.sns) == ["critical/0"]
    error_message = "A level with an empty list must get no rule and no target."
  }
}

run "no_topics_means_no_level_rules" {
  command = plan

  assert {
    condition = (
      length(aws_cloudwatch_event_rule.sns_level) == 0 &&
      length(aws_cloudwatch_event_target.sns) == 0 &&
      keys(aws_cloudwatch_metric_alarm.alert_rule_failed_invocations) == ["alert_bad_run_row", "alert_events", "cw_alarm_alert"]
    )
    error_message = "Without topics there must be no level rules, targets or their alarms."
  }
}

run "refuses_six_topics_on_one_level" {
  command = plan

  variables {
    alert_sns_topic_arns = {
      critical = [for i in range(6) : "arn:aws:sns:eu-west-1:123456789012:pager-${i}"]
    }
  }

  expect_failures = [var.alert_sns_topic_arns]
}

run "refuses_unknown_level" {
  command = plan

  variables {
    alert_sns_topic_arns = {
      urgent = ["arn:aws:sns:eu-west-1:123456789012:pager"]
    }
  }

  expect_failures = [var.alert_sns_topic_arns]
}

run "refuses_non_sns_arn" {
  command = plan

  variables {
    alert_sns_topic_arns = {
      critical = ["arn:aws:sqs:eu-west-1:123456789012:pager"]
    }
  }

  expect_failures = [var.alert_sns_topic_arns]
}

run "refuses_repeated_topic_on_one_level" {
  command = plan

  variables {
    alert_sns_topic_arns = {
      critical = ["arn:aws:sns:eu-west-1:123456789012:pager", "arn:aws:sns:eu-west-1:123456789012:pager"]
    }
  }

  expect_failures = [var.alert_sns_topic_arns]
}
