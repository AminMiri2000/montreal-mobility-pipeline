from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta, timezone

import pytest

from mobility_pipeline.events import Event, from_epoch, require_utc, utc_now

T0 = datetime(2026, 12, 13, 5, 0, tzinfo=UTC)


def make_event(**overrides: object) -> Event:
    fields: dict[str, object] = {
        "source": "bixi",
        "entity": "station_status",
        "key": "3",
        "event_time": T0,
        "ingest_time": T0 + timedelta(seconds=30),
        "poll_id": "p1",
        "payload": {"b": 1, "a": "é"},
    }
    fields.update(overrides)
    return Event(**fields)  # type: ignore[arg-type]


def test_event_id_identifies_the_fact_not_the_fetch() -> None:
    first = make_event()
    refetched = make_event(ingest_time=T0 + timedelta(minutes=15), poll_id="p2", payload={"b": 2})
    assert first.event_id == refetched.event_id
    assert len(first.event_id) == 32


@pytest.mark.parametrize(
    "change",
    [{"key": "4"}, {"entity": "station_information"}, {"event_time": T0 + timedelta(seconds=1)}],
)
def test_event_id_changes_with_the_fact(change: dict[str, object]) -> None:
    assert make_event().event_id != make_event(**change).event_id


def test_times_are_normalised_to_utc() -> None:
    eastern = timezone(timedelta(hours=-5))
    event = make_event(event_time=datetime(2026, 12, 13, 0, 0, tzinfo=eastern))
    assert event.event_time == T0
    assert event.event_time.tzinfo == UTC


def test_naive_times_are_rejected() -> None:
    with pytest.raises(ValueError, match="timezone-aware"):
        make_event(event_time=datetime(2026, 12, 13, 5, 0))  # noqa: DTZ001 - deliberately naive


@pytest.mark.parametrize("name", ["source", "entity", "key", "poll_id"])
def test_identity_fields_must_not_be_empty(name: str) -> None:
    with pytest.raises(ValueError, match=name):
        make_event(**{name: ""})


def test_lag_and_record() -> None:
    event = make_event()
    assert event.lag_seconds == 30
    record = event.to_record()
    assert record["event_id"] == event.event_id
    assert record["envelope_version"] == 1
    # Sorted keys and raw UTF-8 make the text stable and readable.
    assert record["payload"] == '{"a":"é","b":1}'
    assert json.loads(str(record["payload"])) == {"a": "é", "b": 1}


def test_helpers() -> None:
    assert from_epoch(0) == datetime(1970, 1, 1, tzinfo=UTC)
    assert utc_now().tzinfo == UTC
    assert require_utc(T0, "x") is not None
