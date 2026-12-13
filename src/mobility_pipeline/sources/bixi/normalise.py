"""Turn raw GBFS station feeds into typed records and then `Event`s.

Parsing is tolerant by design: one malformed station must not cost us the other
260 in the same poll. Each bad record is counted and logged, and the poll
report surfaces the count, so silent data loss is impossible.

What the source can and cannot tell us, recorded here so the models stay
honest:

* ``last_reported`` is the station's own report time, so it is the event time.
  A station that has not reported since the previous poll repeats the same
  ``last_reported``; the event id is then identical and downstream models keep
  one copy.
* If ``last_reported`` is missing or implausibly in the future, the feed's
  ``last_updated`` is used instead, and ``event_time_source`` says so.
* GBFS has no history: we only see the state at each poll, never the rides in
  between. Anything shorter than the polling interval is invisible.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime, timedelta

from ...events import Event, JsonObject, JsonValue
from .gbfs import GbfsFeed, parse_gbfs_time

logger = logging.getLogger(__name__)

SOURCE = "bixi"
STATION_STATUS = "station_status"
STATION_INFORMATION = "station_information"

# A station clock may run slightly ahead of ours; beyond this skew we distrust it.
MAX_FUTURE_SKEW = timedelta(minutes=5)


class RecordError(ValueError):
    """A single upstream record is unusable (the rest of the feed may be fine)."""


@dataclass(frozen=True)
class NormaliseResult:
    """Events built from one feed, plus how many records were rejected."""

    events: list[Event]
    rejected: int


def _station_id(record: dict[str, JsonValue]) -> str:
    value = record.get("station_id")
    # Some systems publish numeric ids; ids are labels, so keep them as text.
    if isinstance(value, str) and value:
        return value
    if isinstance(value, int) and not isinstance(value, bool):
        return str(value)
    raise RecordError(f"missing or invalid station_id: {value!r}")


def _count(record: dict[str, JsonValue], name: str) -> int:
    value = record.get(name)
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise RecordError(f"{name} must be a non-negative integer, got {value!r}")
    return value


def _optional_count(record: dict[str, JsonValue], name: str) -> int | None:
    return None if record.get(name) is None else _count(record, name)


def _flag(record: dict[str, JsonValue], name: str) -> bool | None:
    """GBFS 1.x encodes booleans as 0/1, 2.x+ as true/false; accept both."""
    value = record.get(name)
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, int) and value in (0, 1):
        return bool(value)
    raise RecordError(f"{name} must be a boolean or 0/1, got {value!r}")


def _number(record: dict[str, JsonValue], name: str) -> float:
    value = record.get(name)
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise RecordError(f"{name} must be a number, got {value!r}")
    return float(value)


@dataclass(frozen=True)
class StationStatus:
    """Availability at one station, as reported in ``station_status``."""

    station_id: str
    num_bikes_available: int
    num_docks_available: int
    num_ebikes_available: int | None
    num_bikes_disabled: int | None
    num_docks_disabled: int | None
    is_installed: bool | None
    is_renting: bool | None
    is_returning: bool | None
    last_reported: datetime | None

    @classmethod
    def from_gbfs(cls, record: dict[str, JsonValue]) -> StationStatus:
        """Validate one station object from the feed."""
        return cls(
            station_id=_station_id(record),
            num_bikes_available=_count(record, "num_bikes_available"),
            num_docks_available=_count(record, "num_docks_available"),
            num_ebikes_available=_optional_count(record, "num_ebikes_available"),
            num_bikes_disabled=_optional_count(record, "num_bikes_disabled"),
            num_docks_disabled=_optional_count(record, "num_docks_disabled"),
            is_installed=_flag(record, "is_installed"),
            is_renting=_flag(record, "is_renting"),
            is_returning=_flag(record, "is_returning"),
            last_reported=parse_gbfs_time(record.get("last_reported")),
        )

    def to_payload(self, feed_last_updated: datetime, event_time_source: str) -> JsonObject:
        return {
            "station_id": self.station_id,
            "num_bikes_available": self.num_bikes_available,
            "num_ebikes_available": self.num_ebikes_available,
            "num_bikes_disabled": self.num_bikes_disabled,
            "num_docks_available": self.num_docks_available,
            "num_docks_disabled": self.num_docks_disabled,
            "is_installed": self.is_installed,
            "is_renting": self.is_renting,
            "is_returning": self.is_returning,
            "last_reported": self.last_reported.isoformat() if self.last_reported else None,
            "feed_last_updated": feed_last_updated.isoformat(),
            "event_time_source": event_time_source,
        }


@dataclass(frozen=True)
class StationInformation:
    """Mostly-static station attributes, as reported in ``station_information``."""

    station_id: str
    name: str
    short_name: str | None
    lat: float
    lon: float
    capacity: int | None

    @classmethod
    def from_gbfs(cls, record: dict[str, JsonValue]) -> StationInformation:
        """Validate one station object from the feed."""
        name = record.get("name")
        # GBFS 3.x localises names as [{"text": ..., "language": ...}].
        if isinstance(name, list) and name and isinstance(name[0], dict):
            name = name[0].get("text")
        if not isinstance(name, str) or not name:
            raise RecordError(f"missing or invalid name: {name!r}")
        lat, lon = _number(record, "lat"), _number(record, "lon")
        if not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise RecordError(f"coordinates out of range: {lat}, {lon}")
        short_name = record.get("short_name")
        return cls(
            station_id=_station_id(record),
            name=name,
            short_name=short_name if isinstance(short_name, str) else None,
            lat=lat,
            lon=lon,
            capacity=_optional_count(record, "capacity"),
        )

    def to_payload(self, feed_last_updated: datetime) -> JsonObject:
        return {
            "station_id": self.station_id,
            "name": self.name,
            "short_name": self.short_name,
            "lat": self.lat,
            "lon": self.lon,
            "capacity": self.capacity,
            "feed_last_updated": feed_last_updated.isoformat(),
        }


def _stations(feed: GbfsFeed) -> Iterable[JsonValue]:
    stations = feed.data.get("stations")
    if not isinstance(stations, list):
        logger.warning("%s has no 'stations' list; treating it as empty", feed.name)
        return []
    return stations


def _choose_event_time(status: StationStatus, feed: GbfsFeed) -> tuple[datetime, str]:
    reported = status.last_reported
    if reported is not None and reported <= feed.fetched_at + MAX_FUTURE_SKEW:
        return reported, "station"
    return feed.last_updated, "feed"


def station_status_events(feed: GbfsFeed, poll_id: str) -> NormaliseResult:
    """One event per station in a ``station_status`` feed."""
    events: list[Event] = []
    rejected = 0
    for raw in _stations(feed):
        try:
            if not isinstance(raw, dict):
                raise RecordError("station entry is not an object")
            status = StationStatus.from_gbfs(raw)
        except RecordError as exc:
            rejected += 1
            logger.warning("Rejected %s record: %s", feed.name, exc)
            continue
        event_time, time_source = _choose_event_time(status, feed)
        events.append(
            Event(
                source=SOURCE,
                entity=STATION_STATUS,
                key=status.station_id,
                event_time=event_time,
                ingest_time=feed.fetched_at,
                poll_id=poll_id,
                payload=status.to_payload(feed.last_updated, time_source),
            )
        )
    return NormaliseResult(events=events, rejected=rejected)


def station_information_events(feed: GbfsFeed, poll_id: str) -> NormaliseResult:
    """One event per station in a ``station_information`` feed.

    Station attributes have no per-station timestamp, so the feed's
    ``last_updated`` is the event time: "these were the attributes as of then".
    """
    events: list[Event] = []
    rejected = 0
    for raw in _stations(feed):
        try:
            if not isinstance(raw, dict):
                raise RecordError("station entry is not an object")
            info = StationInformation.from_gbfs(raw)
        except RecordError as exc:
            rejected += 1
            logger.warning("Rejected %s record: %s", feed.name, exc)
            continue
        events.append(
            Event(
                source=SOURCE,
                entity=STATION_INFORMATION,
                key=info.station_id,
                event_time=feed.last_updated,
                ingest_time=feed.fetched_at,
                poll_id=poll_id,
                payload=info.to_payload(feed.last_updated),
            )
        )
    return NormaliseResult(events=events, rejected=rejected)
