# The checks one pipeline file must pass before its CONFIG row is written. The
# central loader runs them for each file in pipelines_path and modules/pipeline
# for its one file; both stop the plan on any error returned. Creates nothing.

variable "pipeline_id" {
  description = "The pipeline ID: the file name without .yaml or .yml"
  type        = string
}

variable "pipeline_yaml" {
  description = "The pipeline file's contents"
  type        = string
}

variable "mapping" {
  description = "The decoded mapping, with calendars and pipelines maps"
  type        = any
}

locals {
  id = var.pipeline_id
  # A file that does not parse has no pipeline.id, so the file name check
  # reports it and stops the plan before its row is built.
  config    = try(yamldecode(var.pipeline_yaml), null)
  calendars = try([for c in local.config.schedule.exclude.calendars : try(coalesce(tostring(c)), "")], [])
}

output "errors" {
  description = "One line per problem, empty when the file passes"
  value = concat(
    # The Lambdas read the pipeline ID from the PK, so a file named for a
    # different ID would be rejected at load.
    [
      for ok in [try(tostring(local.config.pipeline.id), null) == local.id] :
      "Pipeline file ${local.id}: pipeline.id must equal the file name without .yaml or .yml." if !ok
    ],
    [
      for ok in [contains(keys(var.mapping.pipelines), local.id)] :
      "pipeline ${local.id} has no criticality level; add it to the mapping file" if !ok
    ],
    [
      for c in local.calendars :
      "pipeline ${local.id}: schedule.exclude.calendars names unknown calendar \"${c}\""
      if !contains(keys(var.mapping.calendars), c)
    ],
  )
}
