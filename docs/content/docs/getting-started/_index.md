---
title: Getting Started
weight: 1
description: Deploy Interlock to AWS and configure your first pipeline.
---

Get up and running with Interlock. This section covers prerequisites, deploying the Terraform module, writing pipeline configs, and pushing sensor data.

{{< cards >}}
  {{< card link="installation" title="Installation" subtitle="Prerequisites and deploying the Terraform module." >}}
  {{< card link="quickstart" title="Quickstart" subtitle="Define pipelines, deploy, and push sensor data." >}}
{{< /cards >}}

For a working deployment to compare against, see [interlock-aws-example](https://github.com/dwsmith1983/interlock-aws-example): a demo stack that writes files for five feeds on a planned mix of on-time, slow, missing and late deliveries and a failing job, runs 15 pipelines of Lambda rollups through Interlock, and checks the events Interlock recorded against that plan.
