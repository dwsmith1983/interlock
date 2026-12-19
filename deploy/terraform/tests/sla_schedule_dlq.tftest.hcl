# An SLA alert Scheduler could not deliver, or the sla-monitor failed on every
# try, goes to a queue, and a message in the queue raises an alarm.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

# The env vars, destination and policies hold values a plan knows only when
# overridden.
run "undelivered_sla_alerts_go_to_the_queue" {
  command = plan

  override_resource {
    target          = aws_sqs_queue.sla_schedule_dlq
    override_during = plan
    values = {
      arn = "arn:aws:sqs:eu-west-1:123456789012:sla-schedule-dlq"
    }
  }

  override_resource {
    target          = aws_iam_role.scheduler_sla
    override_during = plan
    values = {
      id  = "scheduler-sla-role"
      arn = "arn:aws:iam::123456789012:role/scheduler-sla-role"
    }
  }

  override_resource {
    target          = aws_iam_role.lambda["sla-monitor"]
    override_during = plan
    values = {
      id  = "sla-monitor-role"
      arn = "arn:aws:iam::123456789012:role/sla-monitor-role"
    }
  }

  assert {
    condition     = aws_sqs_queue.sla_schedule_dlq.name == "test-interlock-sla-schedule-dlq"
    error_message = "The SLA schedule queue must be named {env}-interlock-sla-schedule-dlq."
  }

  assert {
    condition     = aws_sqs_queue.sla_schedule_dlq.message_retention_seconds == 1209600
    error_message = "The SLA schedule queue must keep messages for 14 days."
  }

  assert {
    condition     = aws_lambda_function.watchdog.environment[0].variables["SLA_SCHEDULE_DLQ_ARN"] == aws_sqs_queue.sla_schedule_dlq.arn
    error_message = "The watchdog, which creates the SLA schedules, must get the queue ARN."
  }

  assert {
    condition     = !contains(keys(aws_lambda_function.sla_monitor.environment[0].variables), "SLA_SCHEDULE_DLQ_ARN")
    error_message = "The sla-monitor only deletes SLA schedules and must not get the queue ARN."
  }

  assert {
    condition     = aws_iam_role_policy.scheduler_sla_dlq.role == "scheduler-sla-role"
    error_message = "The Scheduler's queue permission must be on its execution role."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.scheduler_sla_dlq.policy).Statement == [{
      Effect   = "Allow"
      Action   = ["sqs:SendMessage"]
      Resource = [aws_sqs_queue.sla_schedule_dlq.arn]
    }]
    error_message = "Without a KMS key the Scheduler role may send to the SLA schedule queue, and only that."
  }

  assert {
    condition     = aws_lambda_function_event_invoke_config.sla_monitor.function_name == aws_lambda_function.sla_monitor.function_name
    error_message = "The failure destination must belong to the sla-monitor."
  }

  assert {
    condition     = aws_lambda_function_event_invoke_config.sla_monitor.destination_config[0].on_failure[0].destination == aws_sqs_queue.sla_schedule_dlq.arn
    error_message = "Alerts the sla-monitor failed on must go to the SLA schedule queue."
  }

  assert {
    condition     = aws_iam_role_policy.sla_monitor_dlq.role == "sla-monitor-role"
    error_message = "The failure destination's queue permission must be on the sla-monitor's role."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.sla_monitor_dlq.policy).Statement == [{
      Effect   = "Allow"
      Action   = ["sqs:SendMessage"]
      Resource = [aws_sqs_queue.sla_schedule_dlq.arn]
    }]
    error_message = "The sla-monitor must be allowed to send to the SLA schedule queue, and only that."
  }
}

run "scheduler_role_gets_the_given_key" {
  command = plan

  variables {
    kms_key = { arn = "arn:aws:kms:eu-west-1:123456789012:key/test" }
  }

  override_resource {
    target          = aws_sqs_queue.sla_schedule_dlq
    override_during = plan
    values = {
      arn = "arn:aws:sqs:eu-west-1:123456789012:sla-schedule-dlq"
    }
  }

  assert {
    condition     = aws_sqs_queue.sla_schedule_dlq.kms_master_key_id == var.kms_key.arn
    error_message = "The SLA schedule queue must use the given KMS key."
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.scheduler_sla_dlq.policy).Statement == [
      {
        Effect   = "Allow"
        Action   = ["sqs:SendMessage"]
        Resource = [aws_sqs_queue.sla_schedule_dlq.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
        Resource = [var.kms_key.arn]
        Condition = {
          StringEquals = { "kms:ViaService" = "sqs.eu-west-1.amazonaws.com" }
        }
      },
    ]
    error_message = "With a KMS key the Scheduler role must be able to encrypt messages for the queue, through SQS only."
  }

  # The Lambda roles' kms policy covers the sla-monitor's sends to the queue.
  assert {
    condition     = contains(keys(aws_iam_role_policy.kms), "sla-monitor")
    error_message = "With a KMS key the sla-monitor role must be able to encrypt messages for the queue."
  }
}

run "sla_schedule_queue_uses_the_aws_managed_key" {
  command = plan

  assert {
    condition     = aws_sqs_queue.sla_schedule_dlq.kms_master_key_id == "alias/aws/sqs"
    error_message = "The SLA schedule queue must use the AWS managed SQS key when no KMS key is given."
  }
}

run "sla_schedule_queue_has_a_depth_alarm" {
  command = plan

  assert {
    condition     = aws_cloudwatch_metric_alarm.dlq_messages["sla_schedule"].dimensions["QueueName"] == aws_sqs_queue.sla_schedule_dlq.name
    error_message = "The SLA schedule queue must have a depth alarm."
  }

  # The alarm rules match the name, so the alarm reaches the events table and Slack.
  assert {
    condition     = aws_cloudwatch_metric_alarm.dlq_messages["sla_schedule"].alarm_name == "test-interlock-dlq-sla_schedule-depth"
    error_message = "The SLA schedule queue's alarm must be named like the other queue alarms."
  }
}

# The watchdog creates SLA schedules and deletes those of a run it rewrites or
# deletes, in the SLA schedule group only.
run "watchdog_creates_and_deletes_sla_schedules" {
  command = plan

  override_resource {
    target          = aws_iam_role.scheduler_sla
    override_during = plan
    values = {
      arn = "arn:aws:iam::123456789012:role/scheduler-sla-role"
    }
  }

  assert {
    condition = jsondecode(aws_iam_role_policy.watchdog_scheduler.policy).Statement == [
      {
        Effect   = "Allow"
        Action   = ["scheduler:CreateSchedule", "scheduler:DeleteSchedule"]
        Resource = ["arn:aws:scheduler:*:*:schedule/test-interlock-sla/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = ["arn:aws:iam::123456789012:role/scheduler-sla-role"]
      },
    ]
    error_message = "The watchdog must be able to create and delete SLA schedules in the SLA group, and pass only the Scheduler role."
  }
}
