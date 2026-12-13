"""Heartbeats: one event per pipeline run, stored with the data itself.

GitHub's scheduled runs can start late or not at all, and live feeds cannot
be re-fetched afterwards, so a missed run is a permanent gap. Each run
therefore records a heartbeat in the landing zone: when it started and ended,
what triggered it, and how each source fared. Downstream models turn
heartbeats into a "collection gaps" table, and the dashboard shows it, so gaps
are visible instead of silently making averages look smoother than they are.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import datetime

from ..events import Event, JsonObject, JsonValue
from .runner import PollReport

SOURCE = "pipeline"
ENTITY = "heartbeat"


def heartbeat_event(
    reports: Sequence[PollReport],
    poll_id: str,
    runtime: str,
    trigger: str,
    started_at: datetime,
    finished_at: datetime,
) -> Event:
    """Summarise one run as an event keyed by runtime (e.g. ``github-actions``)."""
    sources: list[JsonValue] = []
    for report in reports:
        feeds: list[JsonValue] = [
            {
                "feed": feed.feed,
                "events": feed.events,
                "rejected": feed.rejected,
                "feed_age_seconds": feed.feed_age_seconds,
                "error": feed.error,
            }
            for feed in report.feeds
        ]
        sources.append(
            {
                "source": report.source,
                "status": report.status,
                "skipped": report.skipped,
                "feeds": feeds,
            }
        )
    payload: JsonObject = {
        "runtime": runtime,
        "trigger": trigger,
        "finished_at": finished_at.isoformat(),
        "duration_s": round((finished_at - started_at).total_seconds(), 2),
        "status": overall_status(reports),
        "sources": sources,
    }
    return Event(
        source=SOURCE,
        entity=ENTITY,
        key=runtime,
        event_time=started_at,
        ingest_time=finished_at,
        poll_id=poll_id,
        payload=payload,
    )


def overall_status(reports: Sequence[PollReport]) -> str:
    """Worst status across sources, ignoring sources skipped by configuration."""
    statuses = {report.status for report in reports} - {"skipped"}
    if not statuses:
        return "skipped"
    if statuses == {"ok"}:
        return "ok"
    if statuses == {"failed"}:
        return "failed"
    return "partial"
