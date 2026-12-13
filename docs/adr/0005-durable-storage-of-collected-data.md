# 0005. Hot data in the Actions cache, complete days archived as release assets

- **Status:** accepted
- **Date:** 2026-12-13

## Context

The CI micro-batch runs on throwaway runners, so collected events must be
stored somewhere between runs, for free. Live feeds keep no history: anything
lost is lost for good. Expected volume is small for BIXI (about 260 stations
per poll) and moderate for STM trip updates (every active trip with predictions
for its remaining stops). Storage must be readable later by dbt and by anyone
who wants the raw data.

## Decision

- **Hot store: the GitHub Actions cache.** Each run restores the newest cache
  entry, appends its poll, and saves a new entry. It holds the landing zone,
  the STM schedule versions and small state files (request budget, archive
  progress).
- **Durable store: GitHub release assets.** Once a UTC day is complete, its
  per-poll files are compacted into one Parquet file per source and entity and
  uploaded to a monthly release (`data-YYYY-MM`). Release assets on a public
  repository are free, durable and downloadable without authentication.
- **Prune only what is archived.** The day is marked archived after every
  upload succeeds; only archived days older than two days are removed from the
  hot store. The two-day overlap lets incremental models look back for late
  events without downloading archives.

## Alternatives considered

- **Commit data to the repository (git scraping).** Simple and popular, but 96
  commits a day of binary files bloats history permanently and makes the code
  repository slow to clone.
- **Cloud object storage free tiers (Cloudflare R2, S3, GCS).** The proper
  production answer, but sign-up requires a payment card, which conflicts with
  the strict $0 requirement.
- **Hugging Face Datasets.** Free and data-friendly, but adds an account, a
  token and a second platform for reviewers to trust; releases keep everything
  on GitHub.
- **A data branch with force-pushed snapshots.** Avoids history bloat, but a
  bad push can destroy data, and it is unusual enough to confuse readers.

## Consequences

- If the cache is evicted (unused for 7 days, or the 10 GB repository cap), at
  most the current day is lost; earlier days are in releases.
- Rebuilding the warehouse from scratch means downloading release assets; a
  `restore` command will do this in phase 4.
- Release asset names follow `<source>.<entity>.<YYYY-MM-DD>.parquet`, which is
  a public interface: changing it needs a migration note.
