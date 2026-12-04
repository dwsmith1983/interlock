# Writes one pipeline's CONFIG row to a shared deployment's control table from
# a team's own Terraform. The plan reads the mapping row the central deployment
# wrote and fails with the same messages the central plan gives.

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

variable "pipeline_file" {
  description = "Path to one pipeline YAML file, named after its pipeline.id"
  type        = string
}

variable "control_table_name" {
  description = "The shared deployment's control table (its control_table_name output)"
  type        = string
}

locals {
  pipeline_id   = trimsuffix(trimsuffix(basename(var.pipeline_file), ".yaml"), ".yml")
  pipeline_yaml = file(var.pipeline_file)
  mapping       = jsondecode(jsondecode(data.aws_dynamodb_table_item.mapping.item).mapping.S)

  # An unmarked entry belongs to a file in the central pipelines_path, so
  # writing it here too would give one row two writers.
  errors = concat(
    module.pipeline_checks.errors,
    [
      for e in [try(local.mapping.pipelines[local.pipeline_id], null)] :
      "pipeline ${local.pipeline_id}: mapping entry is not marked team: true"
      if e != null && !try(e.team == true, false)
    ],
  )
}

module "pipeline_checks" {
  source = "../pipeline-checks"

  pipeline_id   = local.pipeline_id
  pipeline_yaml = local.pipeline_yaml
  mapping       = local.mapping
}

# A missing mapping row fails the plan here with the provider's own error.
data "aws_dynamodb_table_item" "mapping" {
  table_name = var.control_table_name
  key = jsonencode({
    PK = { S = "INTERLOCK#MAPPING" }
    SK = { S = "MAPPING" }
  })
}

resource "terraform_data" "checks" {
  lifecycle {
    precondition {
      condition     = length(local.errors) == 0
      error_message = join("\n", local.errors)
    }
  }
}

resource "aws_dynamodb_table_item" "config" {
  table_name = var.control_table_name
  hash_key   = "PK"
  range_key  = "SK"

  item = jsonencode({
    PK     = { S = "PIPELINE#${local.pipeline_id}" }
    SK     = { S = "CONFIG" }
    live   = { S = "CONFIG" }
    config = { S = jsonencode(yamldecode(local.pipeline_yaml)) }
  })

  depends_on = [terraform_data.checks]
}

output "pipeline_id" {
  description = "The pipeline ID the CONFIG row is written under"
  value       = local.pipeline_id
}
