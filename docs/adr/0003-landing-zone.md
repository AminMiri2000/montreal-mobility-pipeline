# 0003. Parquet landing zone, partitioned by ingest time

- **Status:** accepted
- **Date:** 2026-12-13

## Context

Raw events must be stored durably and cheaply, read by dbt/DuckDB, written by
two runtimes (the CI micro-batch and the streaming consumer), and survive
duplicates, retries and late arrivals. Live feeds have no history, so the
landing zone is the only record of what we saw: it must never be rewritten
destructively.

## Decision

- **Format:** Parquet (zstd), one file per poll and entity, written atomically
  (temporary file, then rename).
- **Layout:** Hive-style
  `source=…/entity=…/ingest_date=YYYY-MM-DD/ingest_hour=HH/part-<poll_id>.parquet`.
- **Partitioned by ingest time, not event time.** The landing zone is a log of
  arrivals. A late event lands in the current partition, so old files never
  change and incremental models only scan new partitions. Event-time windows,
  with a lookback for late data, are built in dbt.
- **Columns:** a fixed envelope (`event_id`, `key`, `event_time`,
  `ingest_time`, `poll_id`, `envelope_version`) plus the source fields as JSON
  text in `payload`. Partition values are kept out of the files so DuckDB does
  not see them twice.
- **Idempotency:** the file name comes from the poll id, so a retried batch
  overwrites itself. Duplicate facts across polls are expected and removed
  downstream by `event_id` (source, entity, key, event time).

## Alternatives considered

- **Write directly to DuckDB.** DuckDB allows one writer at a time, so the
  consumer and dbt would contend for the lock; a corrupt file would also lose
  everything at once.
- **JSON Lines.** Human-readable, but several times larger and slower to scan.
- **Partition by event time.** Late events would have to be merged into old
  partitions, breaking the append-only property and complicating incremental
  reads.
- **Typed columns per source instead of a JSON payload.** Faster to query, but
  any upstream field change would break the files already written. Typing
  happens once, in dbt staging models.
- **Delta Lake / Apache Iceberg.** Transactions and compaction are attractive,
  but they add a dependency and concepts the data volume does not need yet. The
  layout keeps that migration open.

## Consequences

- Many small files (one per poll and entity). A compaction step that merges a
  day's files will be added with the daily archive (phase 2).
- Readers must parse `payload`; staging models do this once.
