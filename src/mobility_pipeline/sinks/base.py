"""The sink interface every event destination implements."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Protocol

from ..events import Event


@dataclass(frozen=True)
class SinkResult:
    """What a sink did with one batch.

    Attributes:
        events_written: Number of events accepted.
        locations: Where they went (file paths, topic names), for logs and tests.
    """

    events_written: int
    locations: list[str] = field(default_factory=list)


class EventSink(Protocol):
    """A destination for events.

    Implementations must make `write` idempotent per (poll_id, entity) batch:
    the scheduler or a retry may deliver the same batch twice, and the result
    must be the same as delivering it once. Duplicate *facts* across different
    polls are expected and are removed downstream using `Event.event_id`.
    """

    def write(self, events: Sequence[Event]) -> SinkResult: ...
