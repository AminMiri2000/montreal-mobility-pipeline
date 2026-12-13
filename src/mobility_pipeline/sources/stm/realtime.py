"""Client for STM's GTFS-realtime v2 feeds (vehicle positions, trip updates).

GTFS-realtime is a protobuf snapshot of the network at one instant. Each fetch
costs one request against the key's daily quota, so every request goes through
a `RequestBudget` first.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import requests
from google.protobuf.message import DecodeError
from google.transit import gtfs_realtime_pb2

from ...errors import ConfigError, SourceError
from ...events import Clock, from_epoch, utc_now
from ...quota import RequestBudget
from ..http import get

VEHICLE_POSITIONS = "vehicle_positions"
TRIP_UPDATES = "trip_updates"


@dataclass(frozen=True)
class RealtimeFeed:
    """One decoded GTFS-realtime snapshot.

    Attributes:
        name: ``vehicle_positions`` or ``trip_updates``.
        header_time: The producer's snapshot time, if it sent one.
        message: The decoded ``FeedMessage`` (protobuf, untyped for mypy).
        fetched_at: When we received it (UTC).
        size_bytes: Payload size, logged to watch growth against storage.
    """

    name: str
    header_time: datetime | None
    message: Any
    fetched_at: datetime
    size_bytes: int

    @property
    def snapshot_time(self) -> datetime:
        """Header time when present, else receive time."""
        return self.header_time or self.fetched_at


class GtfsRealtimeClient:
    """Fetches and decodes STM GTFS-realtime feeds within a request budget."""

    def __init__(
        self,
        session: requests.Session,
        api_key: str,
        urls: Mapping[str, str],
        budget: RequestBudget,
        timeout: float = 20.0,
        clock: Clock = utc_now,
    ) -> None:
        if not api_key:
            raise ConfigError("STM_API_KEY is not set; see README → STM developer key")
        self._session = session
        self._api_key = api_key
        self._urls = dict(urls)
        self._budget = budget
        self._timeout = timeout
        self._clock = clock

    def fetch(self, name: str) -> RealtimeFeed:
        """Fetch one feed by name, spending one request of the budget."""
        if name not in self._urls:
            raise SourceError(f"Unknown STM feed {name!r}")
        url = self._urls[name]
        self._budget.spend()
        # The key travels in a header, never in the URL, so it cannot leak
        # into logs or error messages that quote the URL.
        response = get(
            self._session,
            url,
            self._timeout,
            headers={"apiKey": self._api_key, "Accept": "application/x-protobuf"},
        )
        fetched_at = self._clock()
        message = gtfs_realtime_pb2.FeedMessage()
        try:
            message.ParseFromString(response.content)
        except DecodeError as exc:
            raise SourceError(f"STM {name} is not a valid GTFS-realtime message: {exc}") from exc
        header_ts = message.header.timestamp if message.header.HasField("timestamp") else 0
        return RealtimeFeed(
            name=name,
            header_time=from_epoch(header_ts) if header_ts > 0 else None,
            message=message,
            fetched_at=fetched_at,
            size_bytes=len(response.content),
        )
