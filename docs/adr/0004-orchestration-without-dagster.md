# 0004. Orchestrate with GitHub Actions, Docker Compose and make (no Dagster)

- **Status:** accepted
- **Date:** 2026-12-13

## Context

The first portfolio project already demonstrates Dagster (assets, schedules,
sensors). This project's scheduling needs are simple: a fixed 15-minute
micro-batch in CI, and long-running services in the local stack. Dagster also
brought a protobuf/grpcio version conflict with dbt in the first project.

## Decision

- **CI micro-batch:** a scheduled GitHub Actions workflow runs the steps in
  order.
- **Local streaming stack:** Docker Compose runs the broker, producer,
  consumer and stream processor as services, with restart policies.
- **Developer commands:** a cross-platform Makefile calling the package CLI.

## Alternatives considered

- **Dagster.** Excellent lineage and UI, but it would repeat what the first
  project shows, add a heavy dependency set, and does not run streaming
  services anyway.
- **Airflow / Prefect.** Same trade-off, with even more infrastructure for
  Airflow.

## Consequences

- No orchestrator UI; run history lives in the Actions tab, and heartbeats in
  the warehouse provide the operational view.
- The CLI stays the single entry point, so adding an orchestrator later means
  wrapping existing commands, not rewriting logic.
