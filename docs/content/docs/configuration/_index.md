---
title: Configuration
weight: 3
description: Pipeline YAML schema, validation rules, schedules, SLA, and job types.
---

Interlock uses declarative YAML configuration files for pipelines. Pipeline configs define validation rules, schedules, SLA constraints, and job execution, and one mapping file holds the calendars and criticality levels shared across them. This section covers every configuration surface.

{{< cards >}}
  {{< card link="pipelines" title="Pipelines" subtitle="Pipeline schema, validation rules DSL, and readiness evaluation." >}}
  {{< card link="schedules" title="Schedules & SLA" subtitle="Cron schedules, evaluation windows, SLA deadlines, and calendar exclusions." >}}
  {{< card link="triggers" title="Triggers" subtitle="All 8 job types with configuration examples." >}}
  {{< card link="mapping" title="Mapping File" subtitle="Shared skip calendars, pipeline criticality levels, and reminder intervals." >}}
{{< /cards >}}
