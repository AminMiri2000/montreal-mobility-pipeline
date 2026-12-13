"""Types shared by every source's normaliser."""

from __future__ import annotations

from dataclasses import dataclass

from ..events import Event


class RecordError(ValueError):
    """A single upstream record is unusable (the rest of the feed may be fine)."""


@dataclass(frozen=True)
class NormaliseResult:
    """Events built from one feed, plus how many records were rejected."""

    events: list[Event]
    rejected: int
