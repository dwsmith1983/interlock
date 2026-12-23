resource "aws_cloudwatch_event_bus" "interlock" {
  name = "${var.environment}-interlock-events"
  tags = var.tags
}

# No resource policy on the bus: the four publishing roles get events:PutEvents
# through their role policies (lambda.tf), which is enough in one account. A
# bus policy naming roles created in the same apply fails until IAM has
# propagated them.

# Watchdog schedule
resource "aws_cloudwatch_event_rule" "watchdog" {
  name                = "${var.environment}-interlock-watchdog"
  description         = "Periodic watchdog for stale triggers and missed schedules"
  schedule_expression = var.watchdog_schedule
  event_bus_name      = "default" # scheduled rules use default bus
  tags                = var.tags
}

resource "aws_cloudwatch_event_target" "watchdog" {
  rule      = aws_cloudwatch_event_rule.watchdog.name
  target_id = "watchdog-lambda"
  arn       = aws_lambda_function.watchdog.arn
}

resource "aws_lambda_permission" "watchdog_eventbridge" {
  statement_id  = "AllowEventBridgeInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.watchdog.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.watchdog.arn
}

# -----------------------------------------------------------------------------
# EventBridge rule — ALL events → event-sink Lambda (centralized logging)
# -----------------------------------------------------------------------------

resource "aws_cloudwatch_event_rule" "all_events" {
  name           = "${var.environment}-interlock-all-events"
  description    = "Route all interlock events to the event-sink Lambda"
  event_bus_name = aws_cloudwatch_event_bus.interlock.name
  tags           = var.tags

  event_pattern = jsonencode({
    source = ["interlock"]
  })
}

resource "aws_cloudwatch_event_target" "event_sink" {
  rule           = aws_cloudwatch_event_rule.all_events.name
  event_bus_name = aws_cloudwatch_event_bus.interlock.name
  target_id      = "event-sink-lambda"
  arn            = aws_lambda_function.event_sink.arn

  dead_letter_config {
    arn = aws_sqs_queue.event_sink_delivery_dlq.arn
  }

  retry_policy {
    maximum_event_age_in_seconds = local.sink_delivery_max_event_age
    maximum_retry_attempts       = local.sink_delivery_max_retries
  }
}

resource "aws_lambda_permission" "event_sink_eventbridge" {
  statement_id  = "AllowEventBridgeInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.event_sink.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.all_events.arn
}

# -----------------------------------------------------------------------------
# Events EventBridge could not hand to the event-sink (both sink rules). The
# AWS default keeps retrying for 24 hours; one hour bounds how long a gap in
# the events table goes unnoticed before the queue's depth alarm fires.
# Encrypted like the alert queues (alerting.tf), since EventBridge sends as
# events.amazonaws.com.
# -----------------------------------------------------------------------------

locals {
  sink_delivery_max_event_age = 3600
  sink_delivery_max_retries   = 185
}

resource "aws_sqs_queue" "event_sink_delivery_dlq" {
  name                              = "${var.environment}-interlock-event-sink-delivery-dlq"
  message_retention_seconds         = 1209600 # 14 days
  kms_master_key_id                 = local.kms_key_arn
  kms_data_key_reuse_period_seconds = var.kms_key != null ? 300 : null
  sqs_managed_sse_enabled           = var.kms_key == null ? true : null
  tags                              = var.tags
}

resource "aws_sqs_queue_policy" "event_sink_delivery_dlq" {
  queue_url = aws_sqs_queue.event_sink_delivery_dlq.id

  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "events.amazonaws.com" }
      Action    = "sqs:SendMessage"
      Resource  = aws_sqs_queue.event_sink_delivery_dlq.arn
      Condition = {
        ArnEquals = {
          "aws:SourceArn" = [
            aws_cloudwatch_event_rule.all_events.arn,
            aws_cloudwatch_event_rule.cw_alarm_log.arn,
          ]
        }
      }
    }]
  })
}

# -----------------------------------------------------------------------------
# EventBridge rule — alert events → SQS queue (Slack delivery)
# -----------------------------------------------------------------------------

resource "aws_cloudwatch_event_rule" "alert_events" {
  name           = "${var.environment}-interlock-alert-events"
  description    = "Route alert-worthy interlock events to SQS for Slack delivery"
  event_bus_name = aws_cloudwatch_event_bus.interlock.name
  tags           = var.tags

  event_pattern = jsonencode({
    source = ["interlock"]
    detail-type = [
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
  })
}

resource "aws_cloudwatch_event_target" "alert_sqs" {
  rule           = aws_cloudwatch_event_rule.alert_events.name
  event_bus_name = aws_cloudwatch_event_bus.interlock.name
  target_id      = "alert-sqs"
  arn            = aws_sqs_queue.alert.arn
}

# The WATCHDOG_DEGRADED of a RUN# row that cannot be read also goes to Slack.
# A check failure (kind check-failure) stays out.
resource "aws_cloudwatch_event_rule" "alert_bad_run_row" {
  name           = "${var.environment}-interlock-alert-bad-run-row"
  description    = "Route the WATCHDOG_DEGRADED of an unreadable RUN# row to SQS for Slack delivery"
  event_bus_name = aws_cloudwatch_event_bus.interlock.name
  tags           = var.tags

  event_pattern = jsonencode({
    source      = ["interlock"]
    detail-type = ["WATCHDOG_DEGRADED"]
    detail      = { detail = { kind = ["bad-run-row"] } }
  })
}

resource "aws_cloudwatch_event_target" "alert_bad_run_row_sqs" {
  rule           = aws_cloudwatch_event_rule.alert_bad_run_row.name
  event_bus_name = aws_cloudwatch_event_bus.interlock.name
  target_id      = "alert-sqs"
  arn            = aws_sqs_queue.alert.arn
}

# -----------------------------------------------------------------------------
# EventBridge rules: problem events -> SNS topics of their criticality
# -----------------------------------------------------------------------------

locals {
  # Events that page. POST_RUN_DRIFT pages only as MANUAL_RERUN_REQUIRED.
  sns_problem_types = [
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

  # One target per level and topic, keyed by position: a topic created in the
  # same apply has no ARN at plan time. A changed ARN updates its target in
  # place.
  sns_targets = merge([
    for level, arns in var.alert_sns_topic_arns : {
      for idx, arn in arns : "${level}/${idx}" => { level = level, idx = idx, arn = arn }
    }
  ]...)
}

resource "aws_cloudwatch_event_rule" "sns_level" {
  for_each = { for level, arns in var.alert_sns_topic_arns : level => arns if length(arns) > 0 }

  name           = "${var.environment}-interlock-sns-${each.key}"
  description    = "Route ${each.key} interlock problem events to SNS"
  event_bus_name = aws_cloudwatch_event_bus.interlock.name
  tags           = var.tags

  event_pattern = jsonencode({
    source      = ["interlock"]
    detail-type = local.sns_problem_types
    detail      = { criticality = [each.key] }
  })
}

# The message is the event's one-line summary. EventBridge inserts it without
# escaping; the summary holds a level, a valid pipeline ID or interlock, a
# detail type and a run date.
resource "aws_cloudwatch_event_target" "sns" {
  for_each = local.sns_targets

  rule           = aws_cloudwatch_event_rule.sns_level[each.value.level].name
  event_bus_name = aws_cloudwatch_event_bus.interlock.name
  target_id      = "sns-${each.value.idx}"
  arn            = each.value.arn

  input_transformer {
    input_paths    = { summary = "$.detail.summary" }
    input_template = "\"<summary>\""
  }
}

# -----------------------------------------------------------------------------
# CloudWatch Alarm state changes → event pipeline (default bus)
#
# CW alarms automatically publish state-change events to the default bus.
# Input transformers reshape them into InterlockEvent format so event-sink
# and alert-dispatcher handle them natively — no Go code changes needed.
# -----------------------------------------------------------------------------

# Rule: ALL alarm state changes → event-sink (logging)
resource "aws_cloudwatch_event_rule" "cw_alarm_log" {
  name           = "${var.environment}-interlock-cw-alarm-log"
  description    = "Route interlock CloudWatch alarm state changes to event-sink"
  event_bus_name = "default"
  tags           = var.tags

  event_pattern = jsonencode({
    source      = ["aws.cloudwatch"]
    detail-type = ["CloudWatch Alarm State Change"]
    detail = {
      alarmName = [{ prefix = "${var.environment}-interlock-" }]
    }
  })
}

resource "aws_cloudwatch_event_target" "cw_alarm_event_sink" {
  rule      = aws_cloudwatch_event_rule.cw_alarm_log.name
  target_id = "cw-alarm-event-sink"
  arn       = aws_lambda_function.event_sink.arn

  dead_letter_config {
    arn = aws_sqs_queue.event_sink_delivery_dlq.arn
  }

  retry_policy {
    maximum_event_age_in_seconds = local.sink_delivery_max_event_age
    maximum_retry_attempts       = local.sink_delivery_max_retries
  }

  input_transformer {
    input_paths = {
      alarmName = "$.detail.alarmName"
      state     = "$.detail.state.value"
      reason    = "$.detail.state.reason"
      time      = "$.time"
    }

    input_template = <<-EOT
      {
        "source": "interlock",
        "detail-type": "INFRA_ALARM",
        "detail": {
          "pipelineId": "INFRASTRUCTURE",
          "timestamp": "<time>",
          "message": "<alarmName>: <state> — <reason>"
        }
      }
    EOT
  }
}

resource "aws_lambda_permission" "event_sink_cw_alarm" {
  statement_id  = "AllowCWAlarmEventBridgeInvoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.event_sink.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.cw_alarm_log.arn
}

# Rule: ALARM state only → SQS alert queue (Slack). Only the component
# composites and the alarms that notify alone, so one fault posts once.
resource "aws_cloudwatch_event_rule" "cw_alarm_alert" {
  name           = "${var.environment}-interlock-cw-alarm-alert"
  description    = "Route interlock CloudWatch ALARM transitions to Slack"
  event_bus_name = "default"
  tags           = var.tags

  event_pattern = jsonencode({
    source      = ["aws.cloudwatch"]
    detail-type = ["CloudWatch Alarm State Change"]
    detail = {
      alarmName = concat(
        [{ prefix = "${var.environment}-interlock-component-" }],
        local.alarms_notifying_alone,
      )
      state = {
        value = ["ALARM"]
      }
    }
  })
}

resource "aws_cloudwatch_event_target" "cw_alarm_sqs" {
  rule      = aws_cloudwatch_event_rule.cw_alarm_alert.name
  target_id = "cw-alarm-alert-sqs"
  arn       = aws_sqs_queue.alert.arn

  input_transformer {
    input_paths = {
      alarmName = "$.detail.alarmName"
      reason    = "$.detail.state.reason"
    }

    input_template = <<-EOT
      {
        "source": "interlock",
        "detail-type": "INFRA_ALARM",
        "detail": {
          "pipelineId": "INFRASTRUCTURE",
          "message": "<alarmName>: ALARM — <reason>"
        }
      }
    EOT
  }
}
