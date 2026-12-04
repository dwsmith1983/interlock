# Deletion protection is on for all four tables by default, and
# deletion_protection = false turns it off for all of them so that
# terraform destroy can remove a deployment. The control table has the sparse
# live index, and every CONFIG row from pipelines_path carries live = CONFIG.

mock_provider "aws" {
  source = "./tests/mocks"
}

variables {
  environment    = "test"
  dist_path      = "tests/fixtures/dist"
  pipelines_path = ""
}

run "tables_protected_by_default" {
  command = plan

  assert {
    condition = alltrue([
      aws_dynamodb_table.control.deletion_protection_enabled,
      aws_dynamodb_table.joblog.deletion_protection_enabled,
      aws_dynamodb_table.rerun.deletion_protection_enabled,
      aws_dynamodb_table.events.deletion_protection_enabled,
    ])
    error_message = "All four tables must have deletion protection on by default."
  }
}

run "tables_unprotected_when_turned_off" {
  command = plan

  variables {
    deletion_protection = false
  }

  assert {
    condition = !anytrue([
      aws_dynamodb_table.control.deletion_protection_enabled,
      aws_dynamodb_table.joblog.deletion_protection_enabled,
      aws_dynamodb_table.rerun.deletion_protection_enabled,
      aws_dynamodb_table.events.deletion_protection_enabled,
    ])
    error_message = "deletion_protection = false must turn deletion protection off on all four tables."
  }
}

run "control_table_has_the_live_index" {
  command = plan

  variables {
    pipelines_path = "tests/fixtures/pipelines"
    mapping_file   = "tests/fixtures/mapping/valid.yaml"
  }

  assert {
    condition = length(aws_dynamodb_table.control.global_secondary_index) == 1 && alltrue([
      for i in aws_dynamodb_table.control.global_secondary_index :
      i.name == "live" && i.hash_key == "live" && (i.range_key == null || i.range_key == "") && i.projection_type == "ALL"
    ]) && contains([for a in aws_dynamodb_table.control.attribute : "${a.name}:${a.type}"], "live:S")
    error_message = "The control table must have one index, live, keyed by the string attribute live alone, projecting all attributes."
  }

  assert {
    condition     = jsondecode(aws_dynamodb_table_item.pipeline_config["orders-daily"].item).live.S == "CONFIG"
    error_message = "A CONFIG row from pipelines_path must carry live = CONFIG."
  }
}
