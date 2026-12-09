# Only the stream-router, orchestrator, sla-monitor and watchdog publish to the
# Interlock bus, through the PutEvents policies on their roles. The module sets
# no resource policy on the bus: in one account an identity policy is enough to
# put events, and a bus policy naming roles created in the same apply fails
# until IAM has propagated them.
#
# The provider's aws_cloudwatch_event_bus has no policy attribute, so no test
# here can show the bus has no resource policy; eventbridge.tf must not declare
# an aws_cloudwatch_event_bus_policy.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

# The bus ARN and role IDs are known in a plan only when overridden. An
# overridden role also needs a valid ARN, which its Lambda function checks.
run "only_publishers_may_put_events_on_the_bus" {
  command = plan

  override_resource {
    target          = aws_cloudwatch_event_bus.interlock
    override_during = plan
    values = {
      arn = "arn:aws:events:eu-west-1:123456789012:event-bus/test-interlock-events"
    }
  }

  override_resource {
    target          = aws_iam_role.lambda["stream-router"]
    override_during = plan
    values = {
      id  = "stream-router-role"
      arn = "arn:aws:iam::123456789012:role/stream-router-role"
    }
  }

  override_resource {
    target          = aws_iam_role.lambda["orchestrator"]
    override_during = plan
    values = {
      id  = "orchestrator-role"
      arn = "arn:aws:iam::123456789012:role/orchestrator-role"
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

  override_resource {
    target          = aws_iam_role.lambda["watchdog"]
    override_during = plan
    values = {
      id  = "watchdog-role"
      arn = "arn:aws:iam::123456789012:role/watchdog-role"
    }
  }

  assert {
    condition     = toset(keys(aws_iam_role_policy.eventbridge_put)) == toset(["stream-router", "orchestrator", "sla-monitor", "watchdog"])
    error_message = "Only the stream-router, orchestrator, sla-monitor and watchdog may have the PutEvents policy."
  }

  assert {
    condition = toset([for p in aws_iam_role_policy.eventbridge_put : p.role]) == toset([
      "stream-router-role", "orchestrator-role", "sla-monitor-role", "watchdog-role",
    ])
    error_message = "The PutEvents policies must sit on the four publishing roles."
  }

  assert {
    condition = [
      for s in data.aws_iam_policy_document.eventbridge_put.statement : {
        actions   = toset(s.actions)
        resources = toset(s.resources)
      }
      ] == [{
        actions   = toset(["events:PutEvents"])
        resources = toset(["arn:aws:events:eu-west-1:123456789012:event-bus/test-interlock-events"])
    }]
    error_message = "The PutEvents policy must allow only events:PutEvents, on the Interlock bus only."
  }
}
