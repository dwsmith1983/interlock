# Calls the module with a KMS key created in the same apply, whose ARN is not
# known until the key exists.

variable "environment" {
  type = string
}

variable "dist_path" {
  type = string
}

variable "pipelines_path" {
  type = string
}

resource "aws_kms_key" "k" {}

module "interlock" {
  source = "../../.."

  environment    = var.environment
  dist_path      = var.dist_path
  pipelines_path = var.pipelines_path
  kms_key        = { arn = aws_kms_key.k.arn }
}
