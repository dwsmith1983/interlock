---
title: Mapping File
weight: 4
description: The operations mapping file with shared skip calendars, each pipeline's criticality level and the reminder interval per level.
---

The mapping file is one YAML file, kept by the operations team, that holds what is shared across pipelines: the skip calendars that pipelines name in `schedule.exclude.calendars`, the criticality level of every pipeline, and the reminder interval of each level. Pass its path to the Terraform module as `mapping_file`. `terraform plan` checks it and fails on any problem; `terraform apply` writes it to the control table as one row.

```hcl
module "interlock" {
  source = "path/to/interlock/deploy/terraform"

  environment    = "production"
  dist_path      = "path/to/interlock/deploy/dist"
  pipelines_path = "${path.module}/pipelines"
  mapping_file   = "${path.module}/mapping.yaml"
}
```

## Format

```yaml
calendars:
  company-shutdown:
    - "2026-12-24"
    - { from: "2026-12-27", to: "2026-12-31" }
  public-holidays:
    - "2026-12-25"
    - "2027-01-01"
pipelines:
  orders-daily: { criticality: critical }
  orders-weekly: { criticality: low }
  sales-orders-daily: { criticality: high, team: true }
levels:
  critical: { reminder: 15m }
```

| Key | Required | Description |
|---|---|---|
| `calendars` | no | Calendar name to a list of dates. Each entry is a quoted `"YYYY-MM-DD"` date or an inclusive `{ from: "YYYY-MM-DD", to: "YYYY-MM-DD" }` range with `from` on or before `to`. Quote every date: YAML reads an unquoted `2026-12-24` as a timestamp, and the check refuses it |
| `pipelines` | yes, when `pipelines_path` has files | Pipeline ID to `{ criticality: <level> }`, one entry for each pipeline file and none for IDs that have no file, except those marked `team: true`. The level is `critical`, `high`, `low` or `non-critical`. `team: true` marks a pipeline whose `CONFIG` row a team writes from its own Terraform (see [Team-Owned Pipelines](#team-owned-pipelines)); `team` is `true` or `false`, and left out it is `false` |
| `levels` | no | Level name to `{ reminder: <interval> }`, where the interval is `<n>m` (minutes), `<n>h` (hours) or `none`, with `n` from 1 up. A level left out keeps its default, and a level given must set `reminder` |

Write each key once: YAML keeps only the last of a repeated key, with no error, so a calendar or pipeline listed twice loses its first entry. Quote a calendar or pipeline name that YAML reads as a boolean (`y`, `n`, `yes`, `no`, `on`, `off`). Keys other than `criticality` and `team` under a pipeline entry are not checked.

The levels and their default reminders:

| Level | Default `reminder` |
|---|---|
| `critical` | `10m` |
| `high` | `30m` |
| `low` | `2h` |
| `non-critical` | `none` |

The row always holds all four levels, with the defaults filled in for those the file leaves out. The Lambdas read `calendars`, each pipeline's `criticality` and each level's `reminder` from the row, and every event they publish carries the pipeline's level as `criticality` (see [Event Payload Structure](../../reference/alerting/#event-payload-structure)). A pipeline whose `CONFIG` row has no level in the mapping row, for example a config written by hand, is treated as `critical`, as are an event with no pipeline and a row that cannot be read. A level change reaches events within 5 minutes: each warm orchestrator, watchdog and sla-monitor keeps its own cached copy of the row, and only the stream-router instance that receives the row's stream record reloads at once. A pipeline just raised to `critical` can therefore still publish at its old level for up to 5 minutes. `team` is stored as written.

A level's `reminder` also decides whether a problem stays open. When a pipeline publishes `MANUAL_RERUN_REQUIRED`, `SCHEDULE_MISSED`, `IRREGULAR_SCHEDULE_MISSED`, `SENSOR_DEADLINE_EXPIRED`, `RETRY_EXHAUSTED`, `VALIDATION_EXHAUSTED`, `SLA_BREACH`, `RELATIVE_SLA_BREACH`, `RUN_OVERDUE`, `SFN_TIMEOUT`, `INFRA_FAILURE` or `JOB_OUTCOME_UNKNOWN` for a date, Interlock records the problem as a `PROBLEM#` row in the control table (see [Control Table](../../architecture/aws/#control-table)), unless the pipeline's level has `reminder: none`. A problem raised while its level's reminder is `none` opens no row, so raising the level later does not remind about it. While a row is open the watchdog repeats the problem as `ALERT_REMINDER` each time the level's interval passes (see [Reminders](../../reference/alerting/#reminders)); a level missing from the row, possible only in a row written by hand, reminds on every watchdog pass, and so does every problem when there is no mapping row at all. A reminder can come up to a minute early, since passes do not land exactly on time, or up to one watchdog pass late. The watchdog deletes a row once its problem clears: a run starts, finishes or succeeds, a rerun completes, the pipeline's `CONFIG` row is removed, the pipeline is switched to dry run and the date has not started, an inclusion date is dropped, a calendar comes to exclude the date, or the level's reminder becomes `none` (see [Clearing Open Problems](../../architecture/watchdog/#clearing-open-problems)). A date problem also ends when a later run of the pipeline reaches its start-by, so a level whose interval is longer than the schedule's period (`2h` on an hourly pipeline) gets the first alert and no reminder. A `SENSOR_DEADLINE_EXPIRED`, `INFRA_FAILURE` or `JOB_OUTCOME_UNKNOWN` stays open until a run of the date completes, the next run reaches its start-by, or a calendar or level change clears it. A row whose problem cannot clear on its own and has no later run (the last include date) keeps reminding until a breaker row stops its reminders (see [Stopping Reminders](../../guides/stopping-reminders/)). A clear from a level set to `none`, a calendar change, a switch to dry run or a dropped inclusion date is permanent, even if the change is undone.

With `mapping_file` left empty (the default) no row is written, and a deployment with pipeline files fails the plan, since none of them has a level.

## Checks

The plan collects every problem and fails once, with one line per problem, on `terraform_data.deploy_checks`. A missing file, invalid YAML, or an empty or comment-only file stops the plan earlier, with Terraform's own error instead of one of these messages.

| Problem | Message |
|---|---|
| The file is not a YAML map | `mapping file: must be a map of calendars, pipelines and levels` |
| A top-level key other than `calendars`, `pipelines` or `levels` | `mapping file: unknown key "<key>" (calendars, pipelines, levels)` |
| `calendars`, `pipelines` or `levels` is not a map | `mapping <key>: must be a map` |
| A calendar is not a list | `mapping calendars.<name>: must be a list of dates and from/to ranges` |
| A calendar entry is not a valid date or range: an impossible date (`2026-02-30`), one without zero padding (`2026-1-5`), with spaces, a range missing `from` or `to`, with other keys, or with `to` before `from` | `mapping calendars.<name>[<index>]: "<entry>" is not a YYYY-MM-DD date or a from/to range with from on or before to` |
| A name under `levels` that is not a level | `mapping levels.<name>: unknown level (critical, high, low, non-critical)` |
| A reminder in another format | `mapping levels.<name>.reminder "<value>" must be <n>m, <n>h or none` |
| A pipeline file whose `pipeline.id` differs from its file name without `.yaml` or `.yml` | `Pipeline file <id>: pipeline.id must equal the file name without .yaml or .yml.` |
| A pipeline file with no entry under `pipelines` | `pipeline <id> has no criticality level; add it to the mapping file` |
| A criticality that is not a level | `mapping pipelines.<id>: unknown level "<value>" (critical, high, low, non-critical)` |
| A `team` that is not `true` or `false` | `mapping pipelines.<id>.team "<value>" must be true or false` |
| An entry under `pipelines` with no pipeline file and no `team: true` | `mapping pipelines.<id>: no pipeline with this ID` |
| An entry marked `team: true` that also has a pipeline file | `mapping pipelines.<id>: marked team: true but has a file in pipelines_path` |
| A pipeline naming a calendar the file does not have | `pipeline <id>: schedule.exclude.calendars names unknown calendar "<name>"` |
| A `rate()` `watchdog_schedule` slower than the shortest reminder of a level some pipeline uses | `watchdog_schedule interval <n>m is longer than the shortest reminder interval <m>m (level <name>)` |

`<index>` counts from 0. A date entry is shown as written; a range entry is shown as `{from: X, to: Y}`, with its keys sorted, so `{from: 2026-12-31, to: 2026-12-27}` is the reversed range above. The watchdog check compares the interval with the shortest reminder among the levels that pipelines use, `team: true` entries included, leaving out `none`; an equal interval passes. A `cron()` schedule has no fixed interval and is not checked.

## Team-Owned Pipelines

A team that shares the deployment writes its pipeline's `CONFIG` row with the module in `deploy/terraform/modules/pipeline` (see [Shared Deployment](../../guides/shared-deployment/#from-the-teams-own-terraform)). Its entry here gives the level and carries `team: true`, which lets the entry stand without a file in `pipelines_path` and keeps a file for the same ID out of it, so one row has one writer. The team's plan reads the mapping row and refuses a pipeline with no entry or an entry without `team: true`, a file whose `pipeline.id` differs from its name, and a calendar the row does not have, with the messages above plus `pipeline <id>: mapping entry is not marked team: true`. Add the entry, and apply the central deployment, before the team's first plan.

## The Mapping Row

Terraform writes the row as `PK=INTERLOCK#MAPPING`, `SK=MAPPING`, with the file, converted to JSON, in the `mapping` attribute (see [Control Table](../../architecture/aws/#control-table)). A change to the row, or its removal, reaches the stream-router instance that handles the row's stream record at once; other stream-router instances, the orchestrator and the watchdog pick it up within 5 minutes. The sla-monitor reads the row for each SLA alert of a pipeline that names a calendar, and picks up a level change within 5 minutes.

The Lambdas do not check the row: they trust what Terraform wrote. A row written by hand, for example with `aws dynamodb put-item`, skips every check above, and a malformed date in it is compared as plain text, so it can exclude the wrong dates without any error. A level in it that is not one of the four is treated as `critical`.
