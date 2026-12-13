# Montréal mobility pipeline

[![CI](https://github.com/AminMiri2000/montreal-mobility-pipeline/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/AminMiri2000/montreal-mobility-pipeline/actions/workflows/ci.yml)

A near-real-time data pipeline on Montréal mobility data: **BIXI** bike-share
station availability (GBFS) and **STM** bus positions and delays
(GTFS-realtime). It shows stream ingestion through a Kafka-compatible broker,
event-time windowing with late and duplicate events, time-series modelling in
dbt, alerting, and a public map dashboard, all at a cost of $0.

> **Status:** phase 2 of 6: BIXI and STM ingestion, collected every
> 15 minutes by GitHub Actions. See [the roadmap](#roadmap).

## Architecture

```mermaid
flowchart LR
    subgraph Sources
        BIXI["BIXI GBFS<br/>station status + info"]
        STM["STM GTFS-realtime<br/>vehicles + trip updates"]
    end

    subgraph Ingest["Pollers (same code in both runtimes)"]
        P["poll → normalise → Event"]
    end

    subgraph Local["Local streaming stack (Docker)"]
        RP[("Redpanda topics")]
        C["consumer"]
        W["Quix Streams<br/>5-min windows"]
    end

    L[("Landing zone<br/>Parquet, by ingest hour")]
    DBT["dbt + DuckDB<br/>dedup, windows, marts"]
    A["Alerts<br/>(email once per episode)"]
    D["Map dashboard<br/>(GitHub Pages)"]

    BIXI --> P
    STM --> P
    P -- "GitHub Actions, every 15 min" --> L
    P -- "every 30 s" --> RP --> C --> L
    RP --> W
    L --> DBT --> A
    DBT --> D
```

Every observation becomes an `Event` with two clocks: **event time** (when the
source says it was true) and **ingest time** (when we received it). Pollers
only produce events and sinks only store them, so the free CI micro-batch and
the local streaming demo share all of their code. Why this split is the right
$0 design is in [ADR 0001](docs/adr/0001-free-hosting-two-runtimes.md).

## What the data can and cannot tell us

- **No history before collection started.** GBFS and GTFS-realtime are
  snapshots of *now*. Nothing is backfilled or simulated.
- **Polling misses what happens between polls.** At 15-minute polling the
  public numbers cannot see a station emptying and refilling within that time.
- **BIXI runs a winter network.** From November 16, 2026 to April 14, 2027 the
  feed lists about 260 year-round stations, not the 1,100+ of the summer
  network.
- **Station and bus clocks are trusted but checked.** A station's
  `last_reported` and a bus's GPS timestamp are event times. Timestamps in the
  future fall back to the feed's snapshot time and are flagged
  (`event_time_source = "feed"`).
- **STM delays are estimated from predictions.** GTFS-realtime trip updates
  predict arrivals at the remaining stops; they are not arrival records. Delay
  at a stop is taken from the last prediction before the bus got there, which
  at 15-minute polling can be up to 15 minutes old.
- **STM realtime covers buses only.** The métro is not in these feeds.
- **Scheduled runs can be late or missing.** Every run writes a heartbeat, so
  collection gaps are measurable and shown rather than hidden.

## Quick start (Windows PowerShell, macOS, Linux)

Requires Python 3.11-3.13 and GNU make. On Windows, install make with
`winget install GnuWin32.Make` or `choco install make`; recipes work whether
make uses `cmd.exe` or Git bash, and CI tests both. If your default Python is
outside the range, run e.g. `make install SYSTEM_PYTHON="py -3.13"`.

```powershell
make install          # virtualenv + dependencies + pre-commit hooks
make check-sources    # are the live feeds up, and how fresh are they?
make poll             # poll every source once + heartbeat (what CI runs)
make refresh-gtfs     # STM static schedule, downloaded only when it changed
make landing          # count landed events per source, entity and day
make test             # tests (no network), coverage gate 90%
```

### STM developer key

BIXI needs no key. For STM realtime data, create a free account on the
[STM developer portal](https://portail.developpeurs.stm.info/apihub), add an
application, subscribe it to **GTFS-realtime**, and create a key. Then:

- locally: put `STM_API_KEY=...` in `.env` (git-ignored);
- on GitHub: add it as the repository secret `STM_API_KEY`.

Without a key, STM polling is reported as *skipped* and BIXI collection
carries on. The key allows 10,000 requests a day; the pipeline keeps its own
count and stops at 9,000 (`STM_DAILY_BUDGET`) to leave headroom.

## Scheduled collection

[`collect.yml`](.github/workflows/collect.yml) runs every 15 minutes from
`main`: it refreshes the STM schedule (a conditional request, nearly free when
unchanged), polls every source, writes a heartbeat, and archives each complete
UTC day to a monthly release, `data-YYYY-MM`, as one Parquet file per source and
entity ([ADR 0005](docs/adr/0005-durable-storage-of-collected-data.md)).

- A **partial** run (one feed failed) is a warning, not a failure, so GitHub
  doesn't email for every transient error; the heartbeat keeps the record.
- An optional [healthchecks.io](https://healthchecks.io) check (repository
  secret `HEALTHCHECK_URL`) emails when no run has succeeded for an hour. That
  includes runs GitHub delays, skips, or stops scheduling after 60 days without
  repository activity. It emails on state changes, so an outage is one email.

Run `make help` for every target. Settings come from environment variables or
a `.env` file; see [.env.example](.env.example).

## Project layout

```
src/mobility_pipeline/
  cli.py              entry point (make targets call it)
  ingest/             use cases: poll a source once, hand events to a sink
  sources/            one package per upstream; shared HTTP retries/timeouts
    bixi/             GBFS client (auto-discovery) and normaliser
    stm/              GTFS-realtime client, normaliser, versioned static schedule
  sinks/              event destinations: Parquet landing zone (broker: phase 3)
  archive.py          daily compaction for release upload, safe pruning
  quota.py            persistent daily request budget (STM's 10,000/day)
  events.py           the Event envelope shared by everything
docs/adr/             architecture decision records
tests/                unit tests with mocked HTTP and fixture feeds
scripts/dev.py        cross-platform helpers for the Makefile
```

## Decisions

| ADR | Decision |
| --- | --- |
| [0001](docs/adr/0001-free-hosting-two-runtimes.md) | Free hosting: one code path, CI micro-batch + local streaming stack |
| [0002](docs/adr/0002-broker-and-stream-tooling.md) | Redpanda broker; confluent-kafka and Quix Streams |
| [0003](docs/adr/0003-landing-zone.md) | Parquet landing zone partitioned by ingest time |
| [0004](docs/adr/0004-orchestration-without-dagster.md) | Orchestrate with Actions, Compose and make (no Dagster) |
| [0005](docs/adr/0005-durable-storage-of-collected-data.md) | Hot data in the Actions cache, complete days archived as release assets |

## Roadmap

1. ~~**BIXI ingestion:** event envelope, GBFS client, Parquet landing zone, CLI, CI.~~
2. **STM ingestion + scheduled micro-batch** (this phase): every 15 minutes, with heartbeats and a daily archive.
3. **Streaming stack:** Redpanda, producer, consumer, windowed stream processing.
4. **dbt time-series models:** fill rates, empty/full episodes, delay by route, stop and hour.
5. **Alerts and monitoring:** stations about to run dry, badly delayed routes, dead-man's switch.
6. **Map dashboard** on GitHub Pages, write-up, v1.0.0.

## Data sources and licences

- BIXI station data: © BIXI Montréal, [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/),
  via the public GBFS feed `https://gbfs.velobixi.com/gbfs/gbfs.json`.
- STM schedules and real-time data: © Société de transport de Montréal,
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/), via the STM developer portal.

Code: [MIT](LICENSE).
