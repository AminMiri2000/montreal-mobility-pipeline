# 0001. Free hosting: one code path, two runtimes

- **Status:** accepted
- **Date:** 2026-12-13

## Context

The project must cost $0 and still show stream ingestion, which needs a
message broker and consumers that run continuously. Free always-on compute
that can host a broker is scarce:

- GitHub Actions is free on public repositories, but jobs are short-lived and
  scheduled runs can start late or be skipped. Its terms also limit Actions to
  work related to the repository's software project, so a busy 24/7 loop is
  not an appropriate use.
- A free-tier VM (e.g. Oracle Cloud Always Free) could run the whole stack
  continuously, but sign-up requires a credit card, and idle free instances
  can be reclaimed.
- Managed Kafka offerings are typically time-limited trials or need billing
  details.

The sources themselves are poll-based: BIXI publishes GBFS snapshots (TTL
10 s) and STM publishes GTFS-realtime snapshots behind a quota of 10,000
requests/day per developer. Neither pushes events, so every runtime starts by
polling.

## Decision

Write the ingestion logic once, independent of runtime: a poller turns a feed
snapshot into `Event`s and hands them to an `EventSink`. Run it in two places:

1. **Public micro-batch (GitHub Actions, every 15 minutes).** The poller writes
   straight to the Parquet landing zone; dbt rebuilds the models; the dashboard
   is published to GitHub Pages. This keeps the public site alive at no cost.
2. **Local streaming stack (Docker Compose).** The same poller, every 30 s,
   writes to Redpanda topics; a consumer lands events in the same Parquet
   layout; a stream processor computes 5-minute event-time windows. This is
   the demo of real streaming behaviour.

Both runtimes produce identical landing files, so every downstream model,
test and alert works on either.

Schedule reliability is monitored rather than assumed: each run records a
heartbeat, gaps become a model and a dashboard panel, and an external
dead-man's switch (healthchecks.io, free) emails when no run has completed
for an hour. This also catches GitHub disabling schedules after 60 days
without repository activity.

## Alternatives considered

- **Broker on a free VM, 24/7.** Most faithful to production, rejected for the
  credit-card requirement, the reclaim risk and the ongoing operations work.
- **Poll every 5 minutes in Actions (the cron minimum).** Rejected: about three
  times the runner time and STM requests, for granularity the delayed
  scheduler would not deliver reliably anyway.
- **One long-running Actions job that polls in a loop.** Rejected: it stretches
  the "project-related use" boundary of the Actions terms, and a cancelled or
  timed-out job loses its in-memory state.
- **Separate code for each runtime.** Rejected: twice the code and tests, and
  the public numbers would no longer be produced by the code being demoed.

## Consequences

- The public site is near-real-time at 15-minute granularity; 5-minute windows
  exist only in the local stack. The dashboard states this.
- Late and duplicate events are normal (polling, retries, delayed cron), so
  deduplication and late-data handling are core features, not edge cases.
- Nothing before the first poll exists: there is no backfill, and the
  dashboard shows when collection started.
