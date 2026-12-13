# An event EventBridge could not hand to the event-sink goes to a queue after
# at most an hour of retries, and a message in the queue raises an alarm.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

# The targets and the policy hold values a plan knows only when overridden.
run "undelivered_events_go_to_the_queue" {
  command = plan

  override_resource {
    target          = aws_sqs_queue.event_sink_delivery_dlq
    override_during = plan
    values = {
      arn = "arn:aws:sqs:eu-west-1:123456789012:event-sink-delivery-dlq"
      id  = "https://sqs.eu-west-1.amazonaws.com/123456789012/event-sink-delivery-dlq"
    }
  }

  override_resource {
    target          = aws_cloudwatch_event_rule.all_events
    override_during = plan
    values = {
      arn = "arn:aws:events:eu-west-1:123456789012:rule/test-interlock-events/test-interlock-all-events"
    }
  }

  override_resource {
    target          = aws_cloudwatch_event_rule.cw_alarm_log
    override_during = plan
    values = {
      arn = "arn:aws:events:eu-west-1:123456789012:rule/test-interlock-cw-alarm-log"
    }
  }

  assert {
    condition     = aws_sqs_queue.event_sink_delivery_dlq.name == "test-interlock-event-sink-delivery-dlq"
    error_message = "The delivery queue must be named {env}-interlock-event-sink-delivery-dlq."
  }

  assert {
    condition     = aws_sqs_queue.event_sink_delivery_dlq.message_retention_seconds == 1209600
    error_message = "The delivery queue must keep messages for 14 days."
  }

  assert {
    condition = alltrue([
      for t in [aws_cloudwatch_event_target.event_sink, aws_cloudwatch_event_target.cw_alarm_event_sink] :
      t.dead_letter_config[0].arn == aws_sqs_queue.event_sink_delivery_dlq.arn
    ])
    error_message = "Both event-sink targets must send events they could not deliver to the delivery queue."
  }

  assert {
    condition = alltrue([
      for t in [aws_cloudwatch_event_target.event_sink, aws_cloudwatch_event_target.cw_alarm_event_sink] :
      t.retry_policy[0].maximum_event_age_in_seconds == 3600 && t.retry_policy[0].maximum_retry_attempts == 185
    ])
    error_message = "Both event-sink targets must give up after an hour, retrying up to 185 times."
  }

  assert {
    condition     = aws_sqs_queue_policy.event_sink_delivery_dlq.queue_url == aws_sqs_queue.event_sink_delivery_dlq.id
    error_message = "The policy must be on the delivery queue."
  }

  assert {
    condition = jsondecode(aws_sqs_queue_policy.event_sink_delivery_dlq.policy).Statement == [{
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
    error_message = "Only EventBridge, for the two event-sink rules, may send to the delivery queue."
  }
}

# EventBridge sends as events.amazonaws.com, which the AWS managed SQS key does
# not allow, so the queue uses SQS-managed encryption without a customer key.
run "delivery_queue_uses_sqs_managed_sse" {
  command = plan

  assert {
    condition     = aws_sqs_queue.event_sink_delivery_dlq.sqs_managed_sse_enabled == true
    error_message = "The delivery queue must use SQS-managed encryption when no KMS key is given."
  }

  assert {
    condition     = aws_sqs_queue.event_sink_delivery_dlq.kms_master_key_id == null
    error_message = "The delivery queue must not set a KMS key when none is given."
  }
}

run "delivery_queue_uses_the_given_key" {
  command = plan

  variables {
    kms_key = { arn = "arn:aws:kms:eu-west-1:123456789012:key/test" }
  }

  assert {
    condition     = aws_sqs_queue.event_sink_delivery_dlq.kms_master_key_id == var.kms_key.arn
    error_message = "The delivery queue must use the given KMS key."
  }
}

run "delivery_queue_has_a_depth_alarm" {
  command = plan

  assert {
    condition     = aws_cloudwatch_metric_alarm.dlq_messages["sink_delivery"].dimensions["QueueName"] == aws_sqs_queue.event_sink_delivery_dlq.name
    error_message = "The delivery queue must have a depth alarm."
  }

  # The alarm rules match the name, so the alarm reaches the events table and Slack.
  assert {
    condition     = aws_cloudwatch_metric_alarm.dlq_messages["sink_delivery"].alarm_name == "test-interlock-dlq-sink_delivery-depth"
    error_message = "The delivery queue's alarm must be named like the other queue alarms."
  }
}
