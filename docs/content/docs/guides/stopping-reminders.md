---
title: "Stopping Reminders"
weight: 40
---

# Stopping a Problem's Reminders

An open problem reminds at its level's interval until it clears or the pipeline's next run reaches its start-by (see [Reminders](../../reference/alerting/#reminders)). Some problems never clear on their own: a source feed was retired, or a date will never run. To stop the reminders for one such problem, write a breaker row to the control table. Deleting the row undoes it.

## The Row

| `PK` | `SK` | Attributes |
|---|---|---|
| `PIPELINE#<pipeline id>` | `STOP_REMINDERS#<date>#<type>` | `by` and `why` (optional strings), `ttl` (optional, epoch seconds) |

`<date>` and `<type>` are the last two parts of the alert's `problemKey`. For `key=orders-daily#2026-11-30#SCHEDULE_MISSED` the row is `PK = PIPELINE#orders-daily`, `SK = STOP_REMINDERS#2026-11-30#SCHEDULE_MISSED`. `by` and `why` appear in the event that confirms the stop, so the on-call engineer can see who stopped the reminders and why. A `ttl` is not the time the reminders resume: DynamoDB removes an expired row some time later, usually within a few days, and the reminders resume on the first pass after the row is gone.

## Writing It

With the AWS CLI:

```sh
aws dynamodb put-item --table-name production-interlock-control --item '{
  "PK": {"S": "PIPELINE#orders-daily"},
  "SK": {"S": "STOP_REMINDERS#2026-11-30#SCHEDULE_MISSED"},
  "by": {"S": "jsmith"},
  "why": {"S": "source feed retired, no run expected"}
}'
```

In the AWS console:

1. Open DynamoDB, then Tables, then `<environment>-interlock-control`.
2. Choose Explore table items, then Create item.
3. Set `PK` to `PIPELINE#<pipeline id>` and `SK` to `STOP_REMINDERS#<date>#<type>`.
4. Choose Add new attribute, String, and add `by`; do the same for `why`.
5. Choose Create item.

## What Happens

The next watchdog pass (`watchdog_schedule`, every 5 minutes by default) finds the row and publishes `REMINDERS_STOPPED` in place of the reminder. The event is recorded in the events table, sent to Slack as a reply in the date's thread, and sent to the SNS topics of the pipeline's level, with the summary `CRITICAL orders-daily SCHEDULE_MISSED 2026-11-30 (reminders stopped by jsmith) key=orders-daily#2026-11-30#SCHEDULE_MISSED`. Its detail carries `problemType`, `firstSeen`, and `by` and `why` when the row sets them. Later passes send nothing for that problem.

If no `REMINDERS_STOPPED` appears after a pass, the key matched no open problem: check the pipeline ID, date and type against the alert's `problemKey`, and delete the row. A row that matched no open problem stays until you delete it or its `ttl` removes it, and it would stop a later problem with the same key, announced by `REMINDERS_STOPPED`.

## Undoing It

Delete the row with the same key:

```sh
aws dynamodb delete-item --table-name production-interlock-control --key '{
  "PK": {"S": "PIPELINE#orders-daily"},
  "SK": {"S": "STOP_REMINDERS#2026-11-30#SCHEDULE_MISSED"}
}'
```

The next pass resumes the reminders. If the level's interval has passed since the last reminder, it sends one at once.

## Scope

A breaker row covers one pipeline, one date and one type. Another problem on the same date, such as an `SLA_BREACH` beside a `SCHEDULE_MISSED`, still alerts and reminds, and so does the same type on another date. The watchdog deletes the breaker row on the pass that sees its problem clear or roll over. If a `MANUAL_RERUN_REQUIRED` date's rerun completes and the date needs a manual rerun again before a watchdog pass sees the first problem clear, the new problem keeps the old breaker row, and `REMINDERS_STOPPED` is published again for it.

## Other Ways a Problem Clears

A breaker row is for a problem that will not clear. A problem also clears, and its reminders end, when:

- a rerun of the date succeeds, or the run of a missed date starts;
- a later run of the pipeline reaches its start-by (see [Rollover](../../architecture/watchdog/#rollover));
- the date is added to a calendar the pipeline excludes;
- the pipeline's level has its reminder set to `none`;
- the pipeline is removed (its `CONFIG` row deleted).

See [Reminders](../../reference/alerting/#reminders) and [Clearing Open Problems](../../architecture/watchdog/#clearing-open-problems) for the full rules by type.
