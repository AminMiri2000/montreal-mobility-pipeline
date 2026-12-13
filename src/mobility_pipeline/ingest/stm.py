"""Use case: poll STM's GTFS-realtime feeds once."""

from __future__ import annotations

from collections.abc import Callable, Sequence

from ..errors import PipelineError
from ..events import Clock, utc_now
from ..sinks.base import EventSink
from ..sources.records import NormaliseResult
from ..sources.stm import (
    TRIP_UPDATES,
    VEHICLE_POSITIONS,
    GtfsRealtimeClient,
    RealtimeFeed,
    trip_update_events,
    vehicle_position_events,
)
from .runner import FeedOutput, FeedStep, PollReport, new_poll_id, run_feeds

Normaliser = Callable[[RealtimeFeed, str], NormaliseResult]
STM_NORMALISERS: dict[str, Normaliser] = {
    VEHICLE_POSITIONS: vehicle_position_events,
    TRIP_UPDATES: trip_update_events,
}
STM_FEEDS = tuple(STM_NORMALISERS)


def _step(client: GtfsRealtimeClient, name: str) -> FeedStep:
    def run(poll_id: str) -> FeedOutput:
        feed = client.fetch(name)
        age = (feed.fetched_at - feed.snapshot_time).total_seconds()
        return FeedOutput(STM_NORMALISERS[name](feed, poll_id), age)

    return run


def poll_stm(
    client: GtfsRealtimeClient | None,
    sink: EventSink,
    feeds: Sequence[str] = STM_FEEDS,
    poll_id: str | None = None,
    clock: Clock = utc_now,
    skip_reason: str = "STM_API_KEY is not set",
) -> PollReport:
    """Fetch STM realtime feeds once and write their events to `sink`.

    With no client (no API key configured) the poll is reported as skipped
    rather than failed, so the BIXI half of the pipeline keeps working while
    the key is pending, and the heartbeat records why STM data is missing.
    """
    unknown = sorted(set(feeds) - set(STM_NORMALISERS))
    if unknown:
        raise PipelineError(f"Unknown STM feed(s): {', '.join(unknown)}")
    started_at = clock()
    poll_id = poll_id or new_poll_id(started_at)
    if client is None:
        return PollReport(source="stm", poll_id=poll_id, started_at=started_at, skipped=skip_reason)
    steps = {name: _step(client, name) for name in feeds}
    return run_feeds("stm", steps, sink, poll_id, started_at)
