# -----------------------------------------------------------------------------
# CloudWatch alarms: Lambda errors, SFN failures, DLQ depth, stream lag,
# alert rule delivery failures, watchdog heartbeat, component composites
# -----------------------------------------------------------------------------

locals {
  # Map of Terraform resource key → Lambda function resource for alarm iteration.
  lambda_functions = {
    stream_router    = aws_lambda_function.stream_router
    orchestrator     = aws_lambda_function.orchestrator
    sla_monitor      = aws_lambda_function.sla_monitor
    watchdog         = aws_lambda_function.watchdog
    event_sink       = aws_lambda_function.event_sink
    alert_dispatcher = aws_lambda_function.alert_dispatcher
  }

  # Each component's Lambda, keyed by component. Its Errors alarm joins the
  # component's composite alarm; the other Lambdas' Errors alarms notify alone.
  component_lambdas = {
    stream    = "stream_router"
    execution = "orchestrator"
    watchdog  = "watchdog"
    alerting  = "alert_dispatcher"
  }

  # DLQ resources keyed by a short label.
  dlq_queues = {
    sr_control    = aws_sqs_queue.stream_router_control_dlq
    sr_joblog     = aws_sqs_queue.stream_router_joblog_dlq
    alert         = aws_sqs_queue.alert_dlq
    event_sink    = aws_sqs_queue.event_sink_dlq
    sla_schedule  = aws_sqs_queue.sla_schedule_dlq
    sink_delivery = aws_sqs_queue.event_sink_delivery_dlq
  }

  # Rules that send alerts to the alert queue or SNS, with the bus their metrics carry
  # (null for the default bus, whose rule metrics have no EventBusName).
  alert_rules = merge({
    alert_events = {
      name = aws_cloudwatch_event_rule.alert_events.name
      bus  = aws_cloudwatch_event_bus.interlock.name
    }
    alert_bad_run_row = {
      name = aws_cloudwatch_event_rule.alert_bad_run_row.name
      bus  = aws_cloudwatch_event_bus.interlock.name
    }
    cw_alarm_alert = {
      name = aws_cloudwatch_event_rule.cw_alarm_alert.name
      bus  = null
    }
    }, {
    for level, rule in aws_cloudwatch_event_rule.sns_level : "sns_${level}" => {
      name = rule.name
      bus  = aws_cloudwatch_event_bus.interlock.name
    }
  })

  # Alarms carry no pipeline, so they go to the critical topics, on ALARM only.
  alarm_actions = lookup(var.alert_sns_topic_arns, "critical", [])

  # Watchdog interval in minutes for a rate() schedule; null for cron(), which
  # the heartbeat precondition does not check.
  watchdog_rate = regexall("^rate\\(([0-9]+) (minutes?|hours?|days?)\\)$", var.watchdog_schedule)
  watchdog_interval_minutes = length(local.watchdog_rate) == 0 ? null : (
    tonumber(local.watchdog_rate[0][0]) * {
      minute = 1, minutes = 1, hour = 60, hours = 60, day = 1440, days = 1440
    }[local.watchdog_rate[0][1]]
  )
}

# =============================================================================
# 1. Lambda Error Alarms — one per function
# =============================================================================

resource "aws_cloudwatch_metric_alarm" "lambda_errors" {
  for_each = local.lambda_functions

  alarm_name          = "${var.environment}-interlock-${each.key}-errors"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "Errors"
  namespace           = "AWS/Lambda"
  period              = 300
  statistic           = "Sum"
  threshold           = 1
  alarm_description   = "${each.key} Lambda errors detected"
  treat_missing_data  = "notBreaching"

  dimensions = {
    FunctionName = each.value.function_name
  }

  alarm_actions = contains(values(local.component_lambdas), each.key) ? [] : local.alarm_actions
  tags          = var.tags
}

# =============================================================================
# 2. Step Functions Execution Failure Alarm
# =============================================================================

resource "aws_cloudwatch_metric_alarm" "sfn_failures" {
  alarm_name          = "${var.environment}-interlock-sfn-failures"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "ExecutionsFailed"
  namespace           = "AWS/States"
  period              = 300
  statistic           = "Sum"
  threshold           = 1
  alarm_description   = "Step Functions pipeline execution failures detected"
  treat_missing_data  = "notBreaching"

  dimensions = {
    StateMachineArn = aws_sfn_state_machine.pipeline.arn
  }

  tags = var.tags
}

# =============================================================================
# 3. DLQ Message Count Alarms — fires when any message lands in a DLQ
# =============================================================================

resource "aws_cloudwatch_metric_alarm" "dlq_messages" {
  for_each = local.dlq_queues

  alarm_name          = "${var.environment}-interlock-dlq-${each.key}-depth"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "ApproximateNumberOfMessagesVisible"
  namespace           = "AWS/SQS"
  period              = 300
  statistic           = "Sum"
  threshold           = 1
  alarm_description   = "Messages visible in ${each.key} dead-letter queue"
  treat_missing_data  = "notBreaching"

  dimensions = {
    QueueName = each.value.name
  }

  alarm_actions = local.alarm_actions
  tags          = var.tags
}

# =============================================================================
# 4. DynamoDB Stream Iterator Age Alarm (stream-router, both streams)
# =============================================================================

resource "aws_cloudwatch_metric_alarm" "stream_iterator_age" {
  alarm_name          = "${var.environment}-interlock-stream-router-iterator-age"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "IteratorAge"
  namespace           = "AWS/Lambda"
  period              = 300
  statistic           = "Maximum"
  threshold           = 300000 # 5 minutes in milliseconds
  alarm_description   = "Stream router iterator age exceeds 5 minutes (covers both the control and joblog DynamoDB streams)"
  treat_missing_data  = "notBreaching"

  dimensions = {
    FunctionName = aws_lambda_function.stream_router.function_name
  }

  tags = var.tags
}

# =============================================================================
# 5. Alert Rule Failed Invocation Alarms: EventBridge could not deliver alerts
# =============================================================================

resource "aws_cloudwatch_metric_alarm" "alert_rule_failed_invocations" {
  for_each = local.alert_rules

  alarm_name          = "${var.environment}-interlock-rule-${each.key}-failed-invocations"
  comparison_operator = "GreaterThanOrEqualToThreshold"
  evaluation_periods  = 1
  metric_name         = "FailedInvocations"
  namespace           = "AWS/Events"
  period              = 300
  statistic           = "Sum"
  threshold           = 1
  alarm_description   = "EventBridge rule ${each.value.name} could not deliver alerts to its targets"
  treat_missing_data  = "notBreaching"

  dimensions = merge(
    { RuleName = each.value.name },
    each.value.bus == null ? {} : { EventBusName = each.value.bus },
  )

  tags = var.tags
}

# =============================================================================
# 6. Watchdog Heartbeat Alarm: the watchdog has stopped running
# =============================================================================

# The Errors alarm stays OK when the watchdog is not invoked at all, so this
# alarm counts its invocations and treats periods with no data as breaching.
resource "aws_cloudwatch_metric_alarm" "watchdog_heartbeat" {
  alarm_name          = "${var.environment}-interlock-watchdog-heartbeat"
  comparison_operator = "LessThanThreshold"
  evaluation_periods  = var.watchdog_heartbeat_minutes / 5
  datapoints_to_alarm = var.watchdog_heartbeat_minutes / 5
  metric_name         = "Invocations"
  namespace           = "AWS/Lambda"
  period              = 300
  statistic           = "Sum"
  threshold           = 1
  alarm_description   = "Watchdog has not run for about ${var.watchdog_heartbeat_minutes} minutes (up to about 10 more, from how CloudWatch evaluates missing data); check that the ${aws_cloudwatch_event_rule.watchdog.name} schedule rule is enabled and can invoke the watchdog Lambda. Missed-schedule, SLA, cutoff, stale-run and post-run checks are not running."
  treat_missing_data  = "breaching"

  dimensions = {
    FunctionName = aws_lambda_function.watchdog.function_name
  }

  tags = var.tags

  lifecycle {
    precondition {
      condition = (
        local.watchdog_interval_minutes == null ? true :
        var.watchdog_heartbeat_minutes >= 2 * local.watchdog_interval_minutes
      )
      error_message = "watchdog_heartbeat_minutes must be at least twice the watchdog_schedule interval, or one late run raises the alarm."
    }
  }
}

# =============================================================================
# 7. Component Composite Alarms: one notification per fault
# =============================================================================

locals {
  # A new aws_cloudwatch_metric_alarm resource must join a component here or
  # alarms_notifying_alone below, and the alarm list in
  # tests/composite_alarms.tftest.hcl. The test cannot list resources by type,
  # so an alarm left out of all three never reaches Slack and the tests pass.
  #
  # Alarms that clear by themselves, grouped by component: each component's
  # Lambda Errors alarm plus the alarms one of its faults raises with it.
  component_alarms = {
    for k, others in {
      stream    = [aws_cloudwatch_metric_alarm.stream_iterator_age.alarm_name]
      execution = [aws_cloudwatch_metric_alarm.sfn_failures.alarm_name]
      watchdog  = [aws_cloudwatch_metric_alarm.watchdog_heartbeat.alarm_name]
      alerting  = [for a in aws_cloudwatch_metric_alarm.alert_rule_failed_invocations : a.alarm_name]
    } : k => concat([aws_cloudwatch_metric_alarm.lambda_errors[local.component_lambdas[k]].alarm_name], others)
  }

  # Alarms that notify alone: the dead-letter queue alarms, which stay in ALARM
  # until the queue is drained and would hide later faults inside a composite,
  # and the Errors alarms of Lambdas outside any component.
  alarms_notifying_alone = concat(
    [for a in aws_cloudwatch_metric_alarm.dlq_messages : a.alarm_name],
    [for k, a in aws_cloudwatch_metric_alarm.lambda_errors : a.alarm_name if !contains(values(local.component_lambdas), k)],
  )
}

# A fault often raises several alarms of one component. The members carry no
# actions; the composite notifies once when the first of them goes to ALARM.
resource "aws_cloudwatch_composite_alarm" "component" {
  for_each = local.component_alarms

  alarm_name        = "${var.environment}-interlock-component-${each.key}"
  alarm_rule        = join(" OR ", [for name in each.value : "ALARM(\"${name}\")"])
  alarm_description = "Interlock ${each.key} component: one or more of ${join(", ", each.value)} is in ALARM. The state reason names the alarm that changed."
  alarm_actions     = local.alarm_actions
  tags              = var.tags
}
