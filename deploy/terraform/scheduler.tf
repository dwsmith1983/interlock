# -----------------------------------------------------------------------------
# EventBridge Scheduler — one-time SLA alert schedules
#
# The sla-monitor Lambda creates and deletes one-time schedules dynamically.
# This file provides the schedule group and execution role.
# -----------------------------------------------------------------------------

resource "aws_scheduler_schedule_group" "sla" {
  name = "${var.environment}-interlock-sla"
  tags = var.tags
}

# Execution role for Scheduler to invoke the sla-monitor Lambda
resource "aws_iam_role" "scheduler_sla" {
  name = "${var.environment}-interlock-scheduler-sla"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect    = "Allow"
      Principal = { Service = "scheduler.amazonaws.com" }
      Action    = "sts:AssumeRole"
    }]
  })
  tags = var.tags
}

resource "aws_iam_role_policy" "scheduler_invoke_sla" {
  name = "invoke-sla-monitor"
  role = aws_iam_role.scheduler_sla.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Effect   = "Allow"
      Action   = "lambda:InvokeFunction"
      Resource = aws_lambda_function.sla_monitor.arn
    }]
  })
}

# Scheduler sends an alert it could not deliver to the queue as this role, so
# with a customer managed key the role must also encrypt with it, through SQS
# only.
resource "aws_iam_role_policy" "scheduler_sla_dlq" {
  name = "sqs-dlq"
  role = aws_iam_role.scheduler_sla.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = concat([{
      Effect   = "Allow"
      Action   = ["sqs:SendMessage"]
      Resource = [aws_sqs_queue.sla_schedule_dlq.arn]
      }], var.kms_key == null ? [] : [{
      Effect   = "Allow"
      Action   = ["kms:Decrypt", "kms:GenerateDataKey"]
      Resource = [local.kms_key_arn]
      Condition = {
        StringEquals = { "kms:ViaService" = "sqs.${data.aws_region.current.name}.amazonaws.com" }
      }
    }])
  })
}

# IAM policy for sla-monitor Lambda to manage Scheduler schedules
data "aws_iam_policy_document" "scheduler_manage" {
  statement {
    actions = [
      "scheduler:CreateSchedule",
      "scheduler:DeleteSchedule",
      "scheduler:GetSchedule",
    ]
    resources = [
      "arn:aws:scheduler:*:*:schedule/${aws_scheduler_schedule_group.sla.name}/*",
    ]
  }

  statement {
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.scheduler_sla.arn]
  }
}

resource "aws_iam_role_policy" "sla_monitor_scheduler" {
  name   = "scheduler-manage"
  role   = aws_iam_role.lambda["sla-monitor"].id
  policy = data.aws_iam_policy_document.scheduler_manage.json
}

# IAM policy for watchdog Lambda to create SLA schedules, and to delete those
# of a run whose RUN# row it rewrites or deletes
resource "aws_iam_role_policy" "watchdog_scheduler" {
  name = "scheduler-create"
  role = aws_iam_role.lambda["watchdog"].id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["scheduler:CreateSchedule", "scheduler:DeleteSchedule"]
        Resource = ["arn:aws:scheduler:*:*:schedule/${aws_scheduler_schedule_group.sla.name}/*"]
      },
      {
        Effect   = "Allow"
        Action   = ["iam:PassRole"]
        Resource = [aws_iam_role.scheduler_sla.arn]
      }
    ]
  })
}
