# One fault often raises several alarms of a component. The alarms that clear
# by themselves notify through one composite alarm per component, so the fault
# notifies once. The others notify alone, and the Slack alarm rule matches the
# composites and those alarms only.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

run "components_notify_once_with_topics" {
  command = plan

  variables {
    alert_sns_topic_arns = {
      critical = ["arn:aws:sns:eu-west-1:123456789012:pager"]
      high     = ["arn:aws:sns:eu-west-1:123456789012:email"]
    }
  }

  assert {
    condition = { for k, c in aws_cloudwatch_composite_alarm.component : k => c.alarm_name } == {
      alerting  = "test-interlock-component-alerting"
      execution = "test-interlock-component-execution"
      stream    = "test-interlock-component-stream"
      watchdog  = "test-interlock-component-watchdog"
    }
    error_message = "There must be one composite alarm for each of the four components."
  }

  assert {
    condition = {
      for k, c in aws_cloudwatch_composite_alarm.component :
      k => toset(flatten(regexall("ALARM\\(\"([^\"]+)\"\\)", c.alarm_rule)))
      } == {
      alerting = toset([
        "test-interlock-alert_dispatcher-errors",
        "test-interlock-rule-alert_bad_run_row-failed-invocations",
        "test-interlock-rule-alert_events-failed-invocations",
        "test-interlock-rule-cw_alarm_alert-failed-invocations",
        "test-interlock-rule-sns_critical-failed-invocations",
        "test-interlock-rule-sns_high-failed-invocations",
      ])
      execution = toset(["test-interlock-orchestrator-errors", "test-interlock-sfn-failures"])
      stream    = toset(["test-interlock-stream_router-errors", "test-interlock-stream-router-iterator-age"])
      watchdog  = toset(["test-interlock-watchdog-errors", "test-interlock-watchdog-heartbeat"])
    }
    error_message = "Each composite alarm must name exactly its component's alarms."
  }

  assert {
    condition = alltrue([
      for k, c in aws_cloudwatch_composite_alarm.component :
      c.alarm_rule == join(" OR ", regexall("ALARM\\(\"[^\"]+\"\\)", c.alarm_rule)) &&
      strcontains(c.alarm_description, k) &&
      alltrue([for m in flatten(regexall("ALARM\\(\"([^\"]+)\"\\)", c.alarm_rule)) : strcontains(c.alarm_description, m)])
    ])
    error_message = "Each composite rule must be its members' ALARM terms joined by OR, and its description must name the component and members."
  }

  assert {
    condition = alltrue([
      for c in values(aws_cloudwatch_composite_alarm.component) :
      c.alarm_actions == toset(["arn:aws:sns:eu-west-1:123456789012:pager"]) &&
      try(length(c.ok_actions), 0) == 0 &&
      try(length(c.insufficient_data_actions), 0) == 0
    ])
    error_message = "Each composite must notify the critical topics on ALARM only."
  }

  # The dead-letter queue alarms stay in ALARM until drained, which would hold
  # a composite in ALARM and hide later faults.
  assert {
    condition = (
      jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.alarmName[0] == { prefix = "test-interlock-component-" } &&
      toset([
        for n in jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.alarmName : n if can(tostring(n))
        ]) == toset([
        "test-interlock-dlq-alert-depth",
        "test-interlock-dlq-event_sink-depth",
        "test-interlock-dlq-sink_delivery-depth",
        "test-interlock-dlq-sla_schedule-depth",
        "test-interlock-dlq-sr_control-depth",
        "test-interlock-dlq-sr_joblog-depth",
        "test-interlock-event_sink-errors",
        "test-interlock-sla_monitor-errors",
      ]) &&
      length(jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.alarmName) == 9 &&
      jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.state == { value = ["ALARM"] }
    )
    error_message = "The Slack alarm rule must match the component prefix and exactly the queue, sla_monitor and event_sink alarms, on ALARM."
  }

  # Both directions: no alarm is left out, none is in two places, and nothing
  # listed is missing from the metric alarms.
  assert {
    condition = (
      length(concat(
        [for n in jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.alarmName : n if can(tostring(n))],
        flatten([for c in values(aws_cloudwatch_composite_alarm.component) : regexall("ALARM\\(\"([^\"]+)\"\\)", c.alarm_rule)]),
        )) == length(concat(
        values(aws_cloudwatch_metric_alarm.lambda_errors),
        values(aws_cloudwatch_metric_alarm.dlq_messages),
        values(aws_cloudwatch_metric_alarm.alert_rule_failed_invocations),
        [aws_cloudwatch_metric_alarm.sfn_failures, aws_cloudwatch_metric_alarm.stream_iterator_age, aws_cloudwatch_metric_alarm.watchdog_heartbeat],
      )) &&
      toset(concat(
        [for n in jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.alarmName : n if can(tostring(n))],
        flatten([for c in values(aws_cloudwatch_composite_alarm.component) : regexall("ALARM\\(\"([^\"]+)\"\\)", c.alarm_rule)]),
        )) == toset([for a in concat(
          values(aws_cloudwatch_metric_alarm.lambda_errors),
          values(aws_cloudwatch_metric_alarm.dlq_messages),
          values(aws_cloudwatch_metric_alarm.alert_rule_failed_invocations),
          [aws_cloudwatch_metric_alarm.sfn_failures, aws_cloudwatch_metric_alarm.stream_iterator_age, aws_cloudwatch_metric_alarm.watchdog_heartbeat],
      ) : a.alarm_name])
    )
    error_message = "Every metric alarm must be a member of exactly one composite or notify alone."
  }

  assert {
    condition = alltrue([
      for a in concat(
        values(aws_cloudwatch_metric_alarm.lambda_errors),
        values(aws_cloudwatch_metric_alarm.dlq_messages),
        values(aws_cloudwatch_metric_alarm.alert_rule_failed_invocations),
        [aws_cloudwatch_metric_alarm.sfn_failures, aws_cloudwatch_metric_alarm.stream_iterator_age, aws_cloudwatch_metric_alarm.watchdog_heartbeat],
      ) :
      (
        contains([for n in jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.alarmName : n if can(tostring(n))], a.alarm_name) ?
        a.alarm_actions == toset(["arn:aws:sns:eu-west-1:123456789012:pager"]) :
        try(length(a.alarm_actions), 0) == 0
      ) &&
      try(length(a.ok_actions), 0) == 0 &&
      try(length(a.insufficient_data_actions), 0) == 0
    ])
    error_message = "Alarms that notify alone must notify the critical topics on ALARM only, and composite members nothing."
  }

  # The events table still gets every alarm change, members included.
  assert {
    condition     = jsondecode(aws_cloudwatch_event_rule.cw_alarm_log.event_pattern).detail.alarmName == [{ prefix = "test-interlock-" }]
    error_message = "The events table rule must keep the broad interlock- prefix."
  }
}

run "alerting_component_without_topics" {
  command = plan

  assert {
    condition = toset(flatten(regexall("ALARM\\(\"([^\"]+)\"\\)", aws_cloudwatch_composite_alarm.component["alerting"].alarm_rule))) == toset([
      "test-interlock-alert_dispatcher-errors",
      "test-interlock-rule-alert_bad_run_row-failed-invocations",
      "test-interlock-rule-alert_events-failed-invocations",
      "test-interlock-rule-cw_alarm_alert-failed-invocations",
    ])
    error_message = "Without topics the alerting composite must name only the dispatcher and the three alert rules."
  }

  assert {
    condition = (
      length(concat(
        [for n in jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.alarmName : n if can(tostring(n))],
        flatten([for c in values(aws_cloudwatch_composite_alarm.component) : regexall("ALARM\\(\"([^\"]+)\"\\)", c.alarm_rule)]),
        )) == length(concat(
        values(aws_cloudwatch_metric_alarm.lambda_errors),
        values(aws_cloudwatch_metric_alarm.dlq_messages),
        values(aws_cloudwatch_metric_alarm.alert_rule_failed_invocations),
        [aws_cloudwatch_metric_alarm.sfn_failures, aws_cloudwatch_metric_alarm.stream_iterator_age, aws_cloudwatch_metric_alarm.watchdog_heartbeat],
      )) &&
      toset(concat(
        [for n in jsondecode(aws_cloudwatch_event_rule.cw_alarm_alert.event_pattern).detail.alarmName : n if can(tostring(n))],
        flatten([for c in values(aws_cloudwatch_composite_alarm.component) : regexall("ALARM\\(\"([^\"]+)\"\\)", c.alarm_rule)]),
        )) == toset([for a in concat(
          values(aws_cloudwatch_metric_alarm.lambda_errors),
          values(aws_cloudwatch_metric_alarm.dlq_messages),
          values(aws_cloudwatch_metric_alarm.alert_rule_failed_invocations),
          [aws_cloudwatch_metric_alarm.sfn_failures, aws_cloudwatch_metric_alarm.stream_iterator_age, aws_cloudwatch_metric_alarm.watchdog_heartbeat],
      ) : a.alarm_name])
    )
    error_message = "Every metric alarm must be a member of exactly one composite or notify alone."
  }

  assert {
    condition = alltrue([
      for a in concat(
        values(aws_cloudwatch_composite_alarm.component),
        values(aws_cloudwatch_metric_alarm.lambda_errors),
        values(aws_cloudwatch_metric_alarm.dlq_messages),
        values(aws_cloudwatch_metric_alarm.alert_rule_failed_invocations),
        [aws_cloudwatch_metric_alarm.sfn_failures, aws_cloudwatch_metric_alarm.stream_iterator_age, aws_cloudwatch_metric_alarm.watchdog_heartbeat],
      ) :
      try(length(a.alarm_actions), 0) == 0 && try(length(a.ok_actions), 0) == 0
    ])
    error_message = "With no critical topics no alarm may have actions."
  }
}
