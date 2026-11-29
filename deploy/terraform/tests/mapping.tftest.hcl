# The mapping file is checked at plan time: every refusal is collected in
# local.deploy_errors and stops the plan through terraform_data.deploy_checks.
# The Lambdas trust the row Terraform writes, so these checks are its only
# validation.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

run "valid_mapping_writes_the_row" {
  command = plan

  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/valid.yaml"
  }

  assert {
    condition     = length(local.deploy_errors) == 0
    error_message = "A valid mapping file must pass every check."
  }

  assert {
    condition = (
      aws_dynamodb_table_item.mapping[0].table_name == aws_dynamodb_table.control.name &&
      jsondecode(aws_dynamodb_table_item.mapping[0].item).PK.S == "INTERLOCK#MAPPING" &&
      jsondecode(aws_dynamodb_table_item.mapping[0].item).SK.S == "MAPPING"
    )
    error_message = "The mapping row must be INTERLOCK#MAPPING / MAPPING in the control table."
  }

  assert {
    condition = jsondecode(jsondecode(aws_dynamodb_table_item.mapping[0].item).mapping.S) == {
      calendars = { company-shutdown = ["2026-12-24", { from = "2026-12-27", to = "2026-12-31" }] }
      pipelines = { orders-daily = { criticality = "critical" } }
      levels = {
        critical       = { reminder = "10m" }
        high           = { reminder = "30m" }
        low            = { reminder = "2h" }
        "non-critical" = { reminder = "none" }
      }
    }
    error_message = "The row must hold the calendars, the pipelines and every level with its default reminder."
  }
}

run "no_mapping_file_and_no_pipelines_writes_no_row" {
  command = plan

  assert {
    condition     = length(aws_dynamodb_table_item.mapping) == 0 && length(local.deploy_errors) == 0
    error_message = "An empty mapping_file with no pipelines must write no row and pass."
  }
}

# Only levels in use count: the pipeline is high, so the unused 10-minute
# critical default is not compared, and a watchdog interval equal to the 1-hour
# high reminder passes.
run "levels_override_defaults_and_only_used_levels_count" {
  command = plan

  variables {
    pipelines_path             = "tests/fixtures/pipelines"
    mapping_file               = "tests/fixtures/mapping/level-override.yaml"
    watchdog_schedule          = "rate(1 hour)"
    watchdog_heartbeat_minutes = 120
  }

  assert {
    condition     = length(local.deploy_errors) == 0
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }

  assert {
    condition = (
      local.mapping.levels.high.reminder == "1h" &&
      local.mapping.levels.critical.reminder == "10m"
    )
    error_message = "A level in the file must replace its default and leave the others."
  }
}

run "cron_watchdog_is_not_checked_against_reminders" {
  command = plan

  variables {
    mapping_file      = "tests/fixtures/mapping/valid.yaml"
    pipelines_path    = "tests/fixtures/pipelines"
    watchdog_schedule = "cron(0 * * * ? *)"
  }

  assert {
    condition     = length(local.deploy_errors) == 0
    error_message = "A cron() watchdog_schedule must skip the reminder check."
  }
}

run "refuses_pipeline_without_level" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/no-pipelines.yaml"
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "pipeline orders-daily has no criticality level; add it to the mapping file"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

# With no mapping file, a pipeline has no level and none of its calendars exist.
run "refuses_pipelines_without_a_mapping_file" {
  command = plan
  variables { pipelines_path = "tests/fixtures/pipelines" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "pipeline orders-daily has no criticality level; add it to the mapping file\npipeline orders-daily: schedule.exclude.calendars names unknown calendar \"company-shutdown\""
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_unknown_criticality" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/unknown-criticality.yaml"
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping pipelines.orders-daily: unknown level \"urgent\" (critical, high, low, non-critical)"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_level_for_missing_pipeline" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/extra-pipeline.yaml"
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping pipelines.orders-hourly: no pipeline with this ID"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_unknown_calendar" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/unknown-calendar.yaml"
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "pipeline orders-daily: schedule.exclude.calendars names unknown calendar \"company-shutdown\""
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_reversed_range" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/reversed-range.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping calendars.company-shutdown[0]: \"{from: 2026-12-31, to: 2026-12-27}\" is not a YYYY-MM-DD date or a from/to range with from on or before to"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_half_open_range" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/half-open-range.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping calendars.company-shutdown[0]: \"{from: 2026-12-27}\" is not a YYYY-MM-DD date or a from/to range with from on or before to"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_extra_range_key" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/extra-range-key.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping calendars.company-shutdown[0]: \"{from: 2026-12-27, note: x, to: 2026-12-31}\" is not a YYYY-MM-DD date or a from/to range with from on or before to"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_unpadded_date" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/unpadded-date.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping calendars.company-shutdown[0]: \"2026-1-5\" is not a YYYY-MM-DD date or a from/to range with from on or before to"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_impossible_date" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/impossible-date.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping calendars.company-shutdown[0]: \"2026-02-30\" is not a YYYY-MM-DD date or a from/to range with from on or before to"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_whitespace_in_date" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/padded-whitespace.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping calendars.company-shutdown[0]: \" 2026-12-24\" is not a YYYY-MM-DD date or a from/to range with from on or before to"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_calendar_that_is_not_a_list" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/calendar-not-list.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping calendars.company-shutdown: must be a list of dates and from/to ranges"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_section_that_is_not_a_map" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/section-not-map.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping calendars: must be a map"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_unknown_top_level_key" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/unknown-key.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping file: unknown key \"calender\" (calendars, pipelines, levels)"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_file_that_is_not_a_map" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/not-a-map.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping file: must be a map of calendars, pipelines and levels"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_bad_reminder" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/bad-reminder.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping levels.high.reminder \"30s\" must be <n>m, <n>h or none"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_unknown_level_name" {
  command = plan
  variables { mapping_file = "tests/fixtures/mapping/unknown-level-name.yaml" }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping levels.urgent: unknown level (critical, high, low, non-critical)"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

# The default critical reminder is 10 minutes.
run "refuses_watchdog_slower_than_reminders" {
  command = plan
  variables {
    pipelines_path             = "tests/fixtures/pipelines"
    mapping_file               = "tests/fixtures/mapping/valid.yaml"
    watchdog_schedule          = "rate(15 minutes)"
    watchdog_heartbeat_minutes = 30
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "watchdog_schedule interval 15m is longer than the shortest reminder interval 10m (level critical)"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_null_calendar_name" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines/null-calendar"
    mapping_file   = "tests/fixtures/mapping/valid.yaml"
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "pipeline orders-daily: schedule.exclude.calendars names unknown calendar \"\""
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

# A team: true entry is written by the team's own Terraform through
# modules/pipeline, so it needs no file in pipelines_path.
run "team_entry_without_a_file_passes" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/team-entry.yaml"
  }
  assert {
    condition     = length(local.deploy_errors) == 0
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
  assert {
    condition     = jsondecode(jsondecode(aws_dynamodb_table_item.mapping[0].item).mapping.S).pipelines["sales-orders-daily"] == { criticality = "critical", team = true }
    error_message = "A team entry must be written to the row as is."
  }
}

# The team entry is the only critical one, so its level sets the shortest reminder.
run "team_entry_level_counts_for_the_watchdog" {
  command = plan
  variables {
    pipelines_path             = "tests/fixtures/pipelines"
    mapping_file               = "tests/fixtures/mapping/team-entry.yaml"
    watchdog_schedule          = "rate(15 minutes)"
    watchdog_heartbeat_minutes = 30
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "watchdog_schedule interval 15m is longer than the shortest reminder interval 10m (level critical)"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_team_that_is_not_a_boolean" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/team-not-bool.yaml"
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping pipelines.orders-daily.team \"yes\" must be true or false"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_team_entry_with_a_file" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/team-with-file.yaml"
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "mapping pipelines.orders-daily: marked team: true but has a file in pipelines_path"
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}

run "refuses_file_named_for_another_id" {
  command = plan
  variables {
    pipelines_path = "tests/fixtures/pipelines/misnamed"
    mapping_file   = "tests/fixtures/mapping/misnamed.yaml"
  }
  expect_failures = [terraform_data.deploy_checks]
  assert {
    condition     = join("\n", local.deploy_errors) == "Pipeline file orders-weekly: pipeline.id must equal the file name without .yaml or .yml."
    error_message = "Unexpected deploy errors: ${join("; ", local.deploy_errors)}"
  }
}
