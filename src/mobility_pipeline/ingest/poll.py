"""Use case: poll a source once and hand its events to a sink.

The same function runs in every runtime. GitHub Actions calls it once per
scheduled job with the landing-zone sink; the local streaming producer (phase
3) calls it in a loop with a broker sink. Only the sink differs.
"""

from __future__ import annotations

import logging
import re
import secrets
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime

from ..errors import PipelineError
from ..events import Clock, utc_now
from ..sinks.base import EventSink
from ..sources.bixi import (
    STATION_INFORMATION,
    STATION_STATUS,
    GbfsClient,
    GbfsFeed,
    NormaliseResult,
    station_information_events,
    station_status_events,
)

logger = logging.getLogger(__name__)

# Feed name -> function that turns the fetched feed into events.
Normaliser = Callable[[GbfsFeed, str], NormaliseResult]
BIXI_NORMALISERS: dict[str, Normaliser] = {
    STATION_INFORMATION: station_information_events,
    STATION_STATUS: station_status_events,
}
BIXI_FEEDS = tuple(BIXI_NORMALISERS)

_POLL_ID = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")


def new_poll_id(started_at: datetime) -> str:
    """Sortable, unique id: UTC start time plus a random suffix."""
    return f"{started_at:%Y%m%dT%H%M%SZ}-{secrets.token_hex(4)}"


@dataclass(frozen=True)
class FeedReport:
    """Outcome of one feed within a poll."""

    feed: str
    events: int = 0
    rejected: int = 0
    feed_age_seconds: float | None = None
    error: str | None = None

    @property
    def ok(self) -> bool:
        return self.error is None


@dataclass(frozen=True)
class PollReport:
    """Outcome of one poll across feeds; drives the CLI exit code and logs."""

    source: str
    poll_id: str
    started_at: datetime
    feeds: list[FeedReport] = field(default_factory=list)
    locations: list[str] = field(default_factory=list)

    @property
    def failed_feeds(self) -> list[FeedReport]:
        return [report for report in self.feeds if not report.ok]

    @property
    def total_events(self) -> int:
        return sum(report.events for report in self.feeds)


def poll_bixi(
    client: GbfsClient,
    sink: EventSink,
    feeds: Sequence[str] = BIXI_FEEDS,
    poll_id: str | None = None,
    clock: Clock = utc_now,
) -> PollReport:
    """Fetch the given BIXI feeds once and write their events to `sink`.

    Feeds are independent: if one fails, the others are still written and the
    failure is reported, because a partial snapshot is more useful than none.
    A sink failure, however, aborts the poll, since nothing could be stored.

    Args:
        client: GBFS client for BIXI.
        sink: Where events go.
        feeds: Feed names to poll (default: station information and status).
        poll_id: Reuse an id to make a retried poll overwrite its own files
            (e.g. the CI run id); a fresh id is generated otherwise.
        clock: Time source, injected for tests.
    """
    unknown = sorted(set(feeds) - set(BIXI_NORMALISERS))
    if unknown:
        raise PipelineError(f"Unknown BIXI feed(s): {', '.join(unknown)}")
    started_at = clock()
    poll_id = poll_id or new_poll_id(started_at)
    if not _POLL_ID.match(poll_id):
        raise PipelineError(f"poll_id {poll_id!r} must be 1-80 letters, digits, '.', '_' or '-'")

    reports: list[FeedReport] = []
    locations: list[str] = []
    for name in feeds:
        try:
            feed = client.fetch(name)
        except PipelineError as exc:
            logger.error("BIXI %s failed: %s", name, exc)
            reports.append(FeedReport(feed=name, error=str(exc)))
            continue
        result = BIXI_NORMALISERS[name](feed, poll_id)
        written = sink.write(result.events)
        locations.extend(written.locations)
        reports.append(
            FeedReport(
                feed=name,
                events=written.events_written,
                rejected=result.rejected,
                feed_age_seconds=round(feed.age_seconds, 1),
            )
        )
        logger.info(
            "BIXI %s: %d events, %d rejected, feed age %.0fs",
            name,
            written.events_written,
            result.rejected,
            feed.age_seconds,
        )
    return PollReport(
        source="bixi",
        poll_id=poll_id,
        started_at=started_at,
        feeds=reports,
        locations=sorted(locations),
    )
