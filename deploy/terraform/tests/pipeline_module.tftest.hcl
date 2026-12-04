# modules/pipeline writes one team-owned CONFIG row. Its plan reads the mapping
# row the central deployment wrote and refuses with the central messages, so a
# team learns about a problem at its own plan rather than at Lambda load.

mock_provider "aws" {}

variables {
  pipeline_file      = "tests/fixtures/team/sales-orders-daily.yaml"
  control_table_name = "test-interlock-control"
}

run "valid_team_config_writes_the_row" {
  command = plan
  module { source = "./modules/pipeline" }
  override_data {
    target = data.aws_dynamodb_table_item.mapping
    values = { item = jsonencode({ mapping = { S = jsonencode({ calendars = { company-shutdown = [] }, pipelines = { sales-orders-daily = { criticality = "high", team = true } } }) } }) }
  }

  assert {
    condition = (
      aws_dynamodb_table_item.config.table_name == "test-interlock-control" &&
      jsondecode(aws_dynamodb_table_item.config.item).PK.S == "PIPELINE#sales-orders-daily" &&
      jsondecode(aws_dynamodb_table_item.config.item).SK.S == "CONFIG" &&
      jsondecode(aws_dynamodb_table_item.config.item).live.S == "CONFIG"
    )
    error_message = "The row must be PIPELINE#sales-orders-daily / CONFIG in the control table, with live = CONFIG."
  }

  assert {
    condition     = jsondecode(jsondecode(aws_dynamodb_table_item.config.item).config.S) == yamldecode(file(var.pipeline_file))
    error_message = "The config attribute must hold the pipeline file as JSON."
  }

  assert {
    condition     = output.pipeline_id == "sales-orders-daily"
    error_message = "The module must return the pipeline ID."
  }
}

run "refuses_pipeline_without_level" {
  command = plan
  module { source = "./modules/pipeline" }
  override_data {
    target = data.aws_dynamodb_table_item.mapping
    values = { item = jsonencode({ mapping = { S = jsonencode({ calendars = { company-shutdown = [] }, pipelines = {} }) } }) }
  }
  expect_failures = [terraform_data.checks]
  assert {
    condition     = join("\n", local.errors) == "pipeline sales-orders-daily has no criticality level; add it to the mapping file"
    error_message = "Unexpected errors: ${join("; ", local.errors)}"
  }
}

run "refuses_unknown_calendar" {
  command = plan
  module { source = "./modules/pipeline" }
  override_data {
    target = data.aws_dynamodb_table_item.mapping
    values = { item = jsonencode({ mapping = { S = jsonencode({ calendars = {}, pipelines = { sales-orders-daily = { criticality = "high", team = true } } }) } }) }
  }
  expect_failures = [terraform_data.checks]
  assert {
    condition     = join("\n", local.errors) == "pipeline sales-orders-daily: schedule.exclude.calendars names unknown calendar \"company-shutdown\""
    error_message = "Unexpected errors: ${join("; ", local.errors)}"
  }
}

run "refuses_file_named_for_another_id" {
  command = plan
  module { source = "./modules/pipeline" }
  variables { pipeline_file = "tests/fixtures/team/renamed.yaml" }
  override_data {
    target = data.aws_dynamodb_table_item.mapping
    values = { item = jsonencode({ mapping = { S = jsonencode({ calendars = {}, pipelines = { renamed = { criticality = "high", team = true } } }) } }) }
  }
  expect_failures = [terraform_data.checks]
  assert {
    condition     = join("\n", local.errors) == "Pipeline file renamed: pipeline.id must equal the file name without .yaml or .yml."
    error_message = "Unexpected errors: ${join("; ", local.errors)}"
  }
}

run "refuses_entry_not_marked_team" {
  command = plan
  module { source = "./modules/pipeline" }
  override_data {
    target = data.aws_dynamodb_table_item.mapping
    values = { item = jsonencode({ mapping = { S = jsonencode({ calendars = { company-shutdown = [] }, pipelines = { sales-orders-daily = { criticality = "high" } } }) } }) }
  }
  expect_failures = [terraform_data.checks]
  assert {
    condition     = join("\n", local.errors) == "pipeline sales-orders-daily: mapping entry is not marked team: true"
    error_message = "Unexpected errors: ${join("; ", local.errors)}"
  }
}

# With no entry there is nothing to mark, so only the shared checks report.
run "refuses_missing_entry_and_unknown_calendar_without_marker_line" {
  command = plan
  module { source = "./modules/pipeline" }
  override_data {
    target = data.aws_dynamodb_table_item.mapping
    values = { item = jsonencode({ mapping = { S = jsonencode({ calendars = {}, pipelines = {} }) } }) }
  }
  expect_failures = [terraform_data.checks]
  assert {
    condition     = join("\n", local.errors) == "pipeline sales-orders-daily has no criticality level; add it to the mapping file\npipeline sales-orders-daily: schedule.exclude.calendars names unknown calendar \"company-shutdown\""
    error_message = "Unexpected errors: ${join("; ", local.errors)}"
  }
}
