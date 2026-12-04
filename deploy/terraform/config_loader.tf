# Read all pipeline YAML files
locals {
  pipeline_files = var.pipelines_path != "" ? fileset(var.pipelines_path, "*.{yaml,yml}") : []
  pipeline_configs = {
    for f in local.pipeline_files :
    trimsuffix(trimsuffix(basename(f), ".yaml"), ".yml") => file("${var.pipelines_path}/${f}")
  }
}

# Write CONFIG rows to control table
resource "aws_dynamodb_table_item" "pipeline_config" {
  for_each   = local.pipeline_configs
  table_name = aws_dynamodb_table.control.name
  hash_key   = "PK"
  range_key  = "SK"

  item = jsonencode({
    PK     = { S = "PIPELINE#${each.key}" }
    SK     = { S = "CONFIG" }
    live   = { S = "CONFIG" }
    config = { S = jsonencode(yamldecode(each.value)) }
  })

  depends_on = [terraform_data.deploy_checks]
}

# The checks each pipeline file must pass, shared with modules/pipeline.
module "pipeline_checks" {
  source   = "./modules/pipeline-checks"
  for_each = local.pipeline_configs

  pipeline_id   = each.key
  pipeline_yaml = each.value
  mapping       = local.mapping
}

# The mapping file: shared skip calendars, each pipeline's criticality level and
# the reminder interval per level. The Lambdas trust the row written from it, so
# every check runs here. Each failed check adds a line to local.deploy_errors,
# and terraform_data.deploy_checks stops the plan with all of them at once.
locals {
  mapping_yaml     = yamldecode(var.mapping_file == "" ? "{}" : file(var.mapping_file))
  mapping_keys     = ["calendars", "pipelines", "levels"]
  mapping_sections = { for k in local.mapping_keys : k => try(merge({}, local.mapping_yaml[k]), {}) }

  level_names       = "critical, high, low, non-critical"
  default_reminders = { critical = "10m", high = "30m", low = "2h", "non-critical" = "none" }

  # A level in the file replaces its default; one left out keeps it.
  mapping_levels = {
    for name, reminder in local.default_reminders : name => {
      reminder = (
        contains(keys(local.mapping_sections.levels), name)
        ? try(coalesce(tostring(local.mapping_sections.levels[name].reminder)), "")
        : reminder
      )
    }
  }

  mapping = {
    calendars = local.mapping_sections.calendars
    pipelines = local.mapping_sections.pipelines
    levels    = local.mapping_levels
  }

  # One entry per calendar date or range. An object entry is shown as
  # {from: X, to: Y} with its keys sorted, so the message can be matched to
  # the file.
  calendar_entries = flatten([
    for name, entries in local.mapping_sections.calendars : [
      for i, e in try(slice(entries, 0, length(entries)), []) : {
        where   = "calendars.${name}[${i}]"
        shown   = try("{${join(", ", [for k, v in e : "${k}: ${try(coalesce(tostring(v)), jsonencode(v))}"])}}", coalesce(tostring(e)), jsonencode(e))
        keys_ok = can(tostring(e)) || try(join(",", sort(keys(e))) == "from,to", false)
        from    = try(coalesce(tostring(e)), coalesce(tostring(e.from)), "")
        to      = try(coalesce(tostring(e)), coalesce(tostring(e.to)), "")
      }
    ]
  ])

  # A team: true entry is written by the team's own Terraform through
  # modules/pipeline, not from pipelines_path.
  team_marked = { for id, p in local.mapping_sections.pipelines : id => try(p.team == true, false) }

  mapping_criticality = {
    for id, p in local.mapping_sections.pipelines : id => try(coalesce(tostring(p.criticality)), "")
  }

  # Reminders of the levels some pipeline uses; an unused level sends none.
  reminder_pattern = "^([1-9][0-9]*)([mh])$"
  reminder_minutes = {
    for name, l in local.mapping_levels :
    name => tonumber(regex(local.reminder_pattern, l.reminder)[0]) * (endswith(l.reminder, "h") ? 60 : 1)
    if can(regex(local.reminder_pattern, l.reminder)) && contains(values(local.mapping_criticality), name)
  }
  shortest_reminder = length(local.reminder_minutes) == 0 ? null : min(values(local.reminder_minutes)...)

  deploy_errors = concat(
    [for y in [local.mapping_yaml] : "mapping file: must be a map of calendars, pipelines and levels" if !can(keys(y))],
    [for k in try(keys(local.mapping_yaml), []) : "mapping file: unknown key \"${k}\" (calendars, pipelines, levels)" if !contains(local.mapping_keys, k)],
    [for k in local.mapping_keys : "mapping ${k}: must be a map" if try(local.mapping_yaml[k], null) != null && !can(merge({}, local.mapping_yaml[k]))],
    [
      for name, entries in local.mapping_sections.calendars :
      "mapping calendars.${name}: must be a list of dates and from/to ranges" if !can(slice(entries, 0, 0))
    ],
    [
      for c in local.calendar_entries :
      "mapping ${c.where}: \"${c.shown}\" is not a YYYY-MM-DD date or a from/to range with from on or before to"
      if !(c.keys_ok && alltrue([
        for d in [c.from, c.to] :
        can(regex("^[0-9]{4}-[0-9]{2}-[0-9]{2}$", d)) && can(formatdate("YYYY", "${d}T00:00:00Z"))
      ]) && try(tonumber(replace(c.from, "-", "")) <= tonumber(replace(c.to, "-", "")), false))
    ],
    [
      for name in keys(local.mapping_sections.levels) :
      "mapping levels.${name}: unknown level (${local.level_names})" if !contains(keys(local.default_reminders), name)
    ],
    [
      for name, l in local.mapping_levels :
      "mapping levels.${name}.reminder \"${l.reminder}\" must be <n>m, <n>h or none"
      if !can(regex("^([1-9][0-9]*[mh]|none)$", l.reminder))
    ],
    # File name, level and calendars of each pipeline file.
    flatten([for c in values(module.pipeline_checks) : c.errors]),
    [
      for id, level in local.mapping_criticality :
      "mapping pipelines.${id}: unknown level \"${level}\" (${local.level_names})"
      if !contains(keys(local.default_reminders), level)
    ],
    [
      for id, p in local.mapping_sections.pipelines :
      "mapping pipelines.${id}.team \"${try(coalesce(tostring(p.team)), jsonencode(p.team))}\" must be true or false"
      if !contains(["true", "false"], try(jsonencode(p.team), "false"))
    ],
    [
      for id in keys(local.mapping_sections.pipelines) :
      "mapping pipelines.${id}: no pipeline with this ID"
      if !contains(keys(local.pipeline_configs), id) && !local.team_marked[id]
    ],
    [
      for id in keys(local.pipeline_configs) :
      "mapping pipelines.${id}: marked team: true but has a file in pipelines_path" if lookup(local.team_marked, id, false)
    ],
    # A cron() watchdog_schedule has no interval to compare and is skipped.
    [
      for m in [local.shortest_reminder] :
      "watchdog_schedule interval ${local.watchdog_interval_minutes}m is longer than the shortest reminder interval ${m}m (level ${[for n, v in local.reminder_minutes : n if v == m][0]})"
      if try(local.watchdog_interval_minutes > m, false)
    ],
  )
}

resource "terraform_data" "deploy_checks" {
  lifecycle {
    precondition {
      condition     = length(local.deploy_errors) == 0
      error_message = join("\n", local.deploy_errors)
    }
  }
}

# The stream-router reloads the mapping on any write or delete of this row; the
# other Lambdas pick it up within 5 minutes.
resource "aws_dynamodb_table_item" "mapping" {
  count      = var.mapping_file == "" ? 0 : 1
  table_name = aws_dynamodb_table.control.name
  hash_key   = "PK"
  range_key  = "SK"

  item = jsonencode({
    PK      = { S = "INTERLOCK#MAPPING" }
    SK      = { S = "MAPPING" }
    mapping = { S = jsonencode(local.mapping) }
  })

  depends_on = [terraform_data.deploy_checks]
}
