"""Run a set of feed steps for one source and collect a report.

Each source module (bixi, stm) only describes its feeds as "fetch and
normalise" steps. This runner applies the policies shared by every source:

* feeds are independent: a failed feed is reported and the others still land,
  because a partial snapshot is more useful than none;
* a sink failure aborts the poll, since nothing could be stored;
* poll ids are validated once, here.
"""

from __future__ import annotations

import logging
import re
import secrets
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import datetime

from ..errors import PipelineError
from ..sinks.base import EventSink
from ..sources.records import NormaliseResult

logger = logging.getLogger(__name__)

_POLL_ID = re.compile(r"^[A-Za-z0-9_.-]{1,80}$")


def new_poll_id(started_at: datetime) -> str:
    """Sortable, unique id: UTC start time plus a random suffix."""
    return f"{started_at:%Y%m%dT%H%M%SZ}-{secrets.token_hex(4)}"


def check_poll_id(poll_id: str) -> str:
    if not _POLL_ID.match(poll_id):
        raise PipelineError(f"poll_id {poll_id!r} must be 1-80 letters, digits, '.', '_' or '-'")
    return poll_id


@dataclass(frozen=True)
class FeedOutput:
    """What one feed step produced: events, plus how stale the snapshot was."""

    result: NormaliseResult
    feed_age_seconds: float | None = None


# Given the poll id, fetch one feed and turn it into events.
FeedStep = Callable[[str], FeedOutput]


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
    """Outcome of one poll of one source; drives exit codes, logs and heartbeats."""

    source: str
    poll_id: str
    started_at: datetime
    feeds: list[FeedReport] = field(default_factory=list)
    locations: list[str] = field(default_factory=list)
    skipped: str | None = None  # why the source was not polled at all

    @property
    def failed_feeds(self) -> list[FeedReport]:
        return [report for report in self.feeds if not report.ok]

    @property
    def total_events(self) -> int:
        return sum(report.events for report in self.feeds)

    @property
    def status(self) -> str:
        """``ok``, ``partial``, ``failed`` or ``skipped``."""
        if self.skipped is not None:
            return "skipped"
        if not self.failed_feeds:
            return "ok"
        return "partial" if len(self.failed_feeds) < len(self.feeds) else "failed"


def run_feeds(
    source: str,
    steps: Mapping[str, FeedStep],
    sink: EventSink,
    poll_id: str,
    started_at: datetime,
) -> PollReport:
    """Run each feed step, write its events, and report per feed."""
    check_poll_id(poll_id)
    reports: list[FeedReport] = []
    locations: list[str] = []
    for name, step in steps.items():
        try:
            output = step(poll_id)
        except PipelineError as exc:
            logger.error("%s %s failed: %s", source, name, exc)
            reports.append(FeedReport(feed=name, error=str(exc)))
            continue
        written = sink.write(output.result.events)
        locations.extend(written.locations)
        age = None if output.feed_age_seconds is None else round(output.feed_age_seconds, 1)
        reports.append(
            FeedReport(
                feed=name,
                events=written.events_written,
                rejected=output.result.rejected,
                feed_age_seconds=age,
            )
        )
        logger.info(
            "%s %s: %d events, %d rejected, feed age %ss",
            source,
            name,
            written.events_written,
            output.result.rejected,
            age,
        )
    return PollReport(
        source=source,
        poll_id=poll_id,
        started_at=started_at,
        feeds=reports,
        locations=sorted(locations),
    )
