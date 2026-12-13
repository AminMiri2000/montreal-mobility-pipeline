"""Use case: poll BIXI's GBFS station feeds once."""

from __future__ import annotations

from collections.abc import Callable, Sequence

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
from .runner import FeedOutput, FeedStep, PollReport, new_poll_id, run_feeds

Normaliser = Callable[[GbfsFeed, str], NormaliseResult]
BIXI_NORMALISERS: dict[str, Normaliser] = {
    STATION_INFORMATION: station_information_events,
    STATION_STATUS: station_status_events,
}
BIXI_FEEDS = tuple(BIXI_NORMALISERS)


def _step(client: GbfsClient, name: str) -> FeedStep:
    def run(poll_id: str) -> FeedOutput:
        feed = client.fetch(name)
        return FeedOutput(BIXI_NORMALISERS[name](feed, poll_id), feed.age_seconds)

    return run


def poll_bixi(
    client: GbfsClient,
    sink: EventSink,
    feeds: Sequence[str] = BIXI_FEEDS,
    poll_id: str | None = None,
    clock: Clock = utc_now,
) -> PollReport:
    """Fetch the given BIXI feeds once and write their events to `sink`.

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
    steps = {name: _step(client, name) for name in feeds}
    return run_feeds("bixi", steps, sink, poll_id or new_poll_id(started_at), started_at)
