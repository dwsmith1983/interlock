# -----------------------------------------------------------------------------
# CloudWatch alarms: Lambda errors, SFN failures, DLQ depth, stream lag,
# alert rule delivery failures, watchdog heartbeat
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

  alarm_actions = local.alarm_actions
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

  alarm_actions = local.alarm_actions
  tags          = var.tags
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

  alarm_actions = local.alarm_actions
  tags          = var.tags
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

  alarm_actions = local.alarm_actions
  tags          = var.tags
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

  alarm_actions = local.alarm_actions
  tags          = var.tags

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
