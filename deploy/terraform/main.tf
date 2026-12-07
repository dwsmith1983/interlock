terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }
}

data "aws_region" "current" {}
data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  # The customer managed key's ARN, or null for AWS managed encryption. Tests
  # for a key use var.kms_key != null: the object is known at plan even when
  # the ARN of a key created in the same apply is not.
  kms_key_arn = var.kms_key == null ? null : var.kms_key.arn
}
