# With a customer managed key, every Lambda role reads or writes a table or
# queue encrypted with it, so every role needs the key. DynamoDB and SQS call
# KMS as the caller: Decrypt for any read or write, GenerateDataKey for an SQS
# send.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

run "cmk_grants_every_lambda_role" {
  command = plan

  variables {
    kms_key = { arn = "arn:aws:kms:eu-west-1:123456789012:key/1234abcd-12ab-34cd-56ef-1234567890ab" }
  }

  assert {
    condition     = length(aws_iam_role_policy.kms) == 6
    error_message = "Every Lambda role must get a KMS policy when kms_key is set."
  }

  assert {
    condition     = toset(keys(aws_iam_role_policy.kms)) == local.lambda_names
    error_message = "The KMS policies must cover exactly the Lambda roles."
  }

  assert {
    condition = alltrue([
      for p in aws_iam_role_policy.kms :
      length(jsondecode(p.policy).Statement) == 1
    ])
    error_message = "Each KMS policy must hold a single statement."
  }

  assert {
    condition = alltrue([
      for p in aws_iam_role_policy.kms :
      jsondecode(p.policy).Statement[0].Effect == "Allow" &&
      jsondecode(p.policy).Statement[0].Resource == [var.kms_key.arn]
    ])
    error_message = "Each KMS policy must allow use of the configured key only."
  }

  assert {
    condition = alltrue([
      for p in aws_iam_role_policy.kms :
      toset(jsondecode(p.policy).Statement[0].Action) == toset(["kms:Decrypt", "kms:GenerateDataKey"])
    ])
    error_message = "Each KMS policy must grant kms:Decrypt and kms:GenerateDataKey."
  }
}

# A key created in the same apply has no ARN until it exists, so the module
# must plan without knowing it.
run "cmk_created_in_the_same_apply_plans" {
  command = plan
  module { source = "./tests/fixtures/kms_unknown" }
}

run "kms_key_rejects_wildcard" {
  command = plan

  variables {
    kms_key = { arn = "*" }
  }

  expect_failures = [var.kms_key]
}

run "kms_key_rejects_alias_arn" {
  command = plan

  variables {
    kms_key = { arn = "arn:aws:kms:eu-west-1:123456789012:alias/interlock" }
  }

  expect_failures = [var.kms_key]
}

run "kms_key_rejects_null_arn" {
  command = plan

  variables {
    kms_key = { arn = null }
  }

  expect_failures = [var.kms_key]
}

run "no_cmk_no_kms_policy" {
  command = plan

  assert {
    condition     = length(aws_iam_role_policy.kms) == 0
    error_message = "No KMS policy may be created without kms_key."
  }
}
