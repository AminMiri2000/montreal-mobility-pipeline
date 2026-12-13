"""The event envelope shared by every source, sink and runtime.

Every observation the pipeline collects (a station's dock count, later a bus
position) becomes one `Event`. Sources only produce events and sinks only
consume them, so the same polling code feeds the Parquet landing zone in the
GitHub Actions micro-batch and a Redpanda topic in the local streaming stack.

Two clocks are kept on purpose:

* ``event_time`` is when the fact was true according to the source (e.g. a
  station's ``last_reported``). Windows and time-series models use it.
* ``ingest_time`` is when we received it. Comparing the two measures source
  lag and identifies late or out-of-order events, which polling cannot avoid.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TypeAlias

# Recursive JSON type: payloads are plain JSON so any sink can serialise them.
JsonValue: TypeAlias = "str | int | float | bool | None | list[JsonValue] | dict[str, JsonValue]"
JsonObject: TypeAlias = dict[str, JsonValue]

# A callable returning the current UTC time; injected so tests control time.
Clock: TypeAlias = Callable[[], datetime]

# Bump when the envelope's fields change, so readers can handle old files.
ENVELOPE_VERSION = 1


def utc_now() -> datetime:
    """Current time as a timezone-aware UTC datetime."""
    return datetime.now(UTC)


def require_utc(value: datetime, name: str) -> datetime:
    """Return `value` if it is timezone-aware, normalised to UTC.

    Naive datetimes are rejected rather than assumed to be UTC: a silently
    misinterpreted local time would shift every window by hours, and in
    Montréal the offset itself changes twice a year.
    """
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware, got naive {value!r}")
    return value.astimezone(UTC)


def from_epoch(seconds: float) -> datetime:
    """Convert POSIX seconds to an aware UTC datetime."""
    return datetime.fromtimestamp(seconds, tz=UTC)


@dataclass(frozen=True, slots=True)
class Event:
    """One observation from one source, in a source-agnostic envelope.

    Attributes:
        source: Upstream system, e.g. ``"bixi"``.
        entity: Kind of record within the source, e.g. ``"station_status"``.
        key: Identifier of the thing observed (station id, vehicle id). Also
            the partition key when the event goes to a broker, so all events
            about one station stay in order on one partition.
        event_time: When the fact was true according to the source (UTC).
        ingest_time: When this pipeline received it (UTC).
        poll_id: Identifies the poll that produced the event, so a batch can be
            traced end to end and written idempotently.
        payload: Source-specific fields, already normalised to plain JSON.
    """

    source: str
    entity: str
    key: str
    event_time: datetime
    ingest_time: datetime
    poll_id: str
    payload: JsonObject = field(default_factory=dict)

    def __post_init__(self) -> None:
        for name in ("source", "entity", "key", "poll_id"):
            if not getattr(self, name):
                raise ValueError(f"Event.{name} must not be empty")
        object.__setattr__(self, "event_time", require_utc(self.event_time, "event_time"))
        object.__setattr__(self, "ingest_time", require_utc(self.ingest_time, "ingest_time"))

    @property
    def event_id(self) -> str:
        """Deterministic id of the *fact*, used for deduplication.

        It covers what was observed and when (source, entity, key, event
        time), not when we fetched it. Polling the same unchanged station
        twice therefore yields two events with the same id, and downstream
        models keep one. The payload is excluded deliberately: a source that
        changes a value without advancing its timestamp is reporting a
        correction, and the latest ingested version should win.
        """
        material = "|".join(
            (self.source, self.entity, self.key, self.event_time.isoformat(timespec="microseconds"))
        )
        return hashlib.sha256(material.encode("utf-8")).hexdigest()[:32]

    @property
    def lag_seconds(self) -> float:
        """Seconds between the fact and its arrival (negative = source clock ahead)."""
        return (self.ingest_time - self.event_time).total_seconds()

    def payload_json(self) -> str:
        """Payload as compact JSON with sorted keys (stable bytes for equal payloads)."""
        return json.dumps(self.payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)

    def to_record(self) -> Mapping[str, object]:
        """Flat representation used by sinks (payload serialised as JSON text)."""
        return {
            "event_id": self.event_id,
            "source": self.source,
            "entity": self.entity,
            "key": self.key,
            "event_time": self.event_time,
            "ingest_time": self.ingest_time,
            "poll_id": self.poll_id,
            "envelope_version": ENVELOPE_VERSION,
            "payload": self.payload_json(),
        }
