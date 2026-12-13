# Montréal mobility pipeline

[![CI](https://github.com/AminMiri2000/montreal-mobility-pipeline/actions/workflows/ci.yml/badge.svg?branch=dev)](https://github.com/AminMiri2000/montreal-mobility-pipeline/actions/workflows/ci.yml)

A near-real-time data pipeline on Montréal mobility data: **BIXI** bike-share
station availability (GBFS) and **STM** bus positions and delays
(GTFS-realtime). It shows stream ingestion through a Kafka-compatible broker,
event-time windowing with late and duplicate events, time-series modelling in
dbt, alerting, and a public map dashboard, all at a cost of $0.

> **Status:** phase 1 of 6, BIXI ingestion into the landing zone.
> See [the roadmap](#roadmap).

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
- **Station clocks are trusted but checked.** A station's `last_reported` is its
  event time. Reports in the future fall back to the feed's update time and are
  flagged (`event_time_source = "feed"`).

## Quick start (Windows PowerShell, macOS, Linux)

Requires Python 3.11-3.13 and GNU make. On Windows, install make with
`winget install GnuWin32.Make` or `choco install make`; recipes work whether
make uses `cmd.exe` or Git bash, and CI tests both. If your default Python is
outside the range, run e.g. `make install SYSTEM_PYTHON="py -3.13"`.

```powershell
make install          # virtualenv + dependencies + pre-commit hooks
make check-sources    # are the live feeds up, and how fresh are they?
make poll-bixi        # one poll into data/landing
make landing          # count landed events per source, entity and day
make test             # tests (no network), coverage gate 90%
```

Run `make help` for every target. Settings come from environment variables or
a `.env` file; see [.env.example](.env.example).

## Project layout

```
src/mobility_pipeline/
  cli.py              entry point (make targets call it)
  ingest/             use cases: poll a source once, hand events to a sink
  sources/            one package per upstream; shared HTTP retries/timeouts
    bixi/             GBFS client (auto-discovery) and normaliser
  sinks/              event destinations: Parquet landing zone (broker: phase 3)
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

## Roadmap

1. **BIXI ingestion** (this phase): event envelope, GBFS client, Parquet landing zone, CLI, CI.
2. **STM ingestion + scheduled micro-batch** every 15 minutes, with heartbeats and a daily archive.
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
