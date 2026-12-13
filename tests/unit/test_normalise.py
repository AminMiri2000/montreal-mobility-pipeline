from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from mobility_pipeline.events import JsonObject
from mobility_pipeline.sources.bixi import (
    GbfsFeed,
    station_information_events,
    station_status_events,
)
from tests.conftest import NOW, load_fixture

FEED_TIME = datetime(2026, 12, 13, 5, 5, 34, tzinfo=UTC)


def feed(name: str, data: JsonObject | None = None, fixture: str | None = None) -> GbfsFeed:
    if data is None:
        data = load_fixture(f"bixi/{fixture or name}.json")["data"]
    return GbfsFeed(
        name=name, url="https://x", last_updated=FEED_TIME, ttl=10, data=data, fetched_at=NOW
    )


def test_station_status_events() -> None:
    result = station_status_events(feed("station_status"), "p1")
    # Station 99 has a negative bike count and one entry is not an object.
    assert result.rejected == 2
    by_key = {event.key: event for event in result.events}
    assert sorted(by_key) == ["15", "3", "42"]

    normal = by_key["3"]
    assert normal.source == "bixi" and normal.entity == "station_status"
    assert normal.event_time == datetime(2026, 12, 13, 5, 5, 26, tzinfo=UTC)
    assert normal.ingest_time == NOW
    assert normal.payload["num_bikes_available"] == 3
    # GBFS 1.x 0/1 flags become real booleans.
    assert normal.payload["is_renting"] is True
    assert normal.payload["event_time_source"] == "station"


def test_stale_station_keeps_its_own_report_time() -> None:
    stale = {e.key: e for e in station_status_events(feed("station_status"), "p1").events}["15"]
    # Twenty minutes old: kept as reported; dedup happens downstream by event_id.
    assert stale.event_time == datetime(2026, 12, 13, 4, 45, 33, tzinfo=UTC)
    assert stale.lag_seconds > 1000


def test_future_report_time_falls_back_to_feed_time() -> None:
    future = {e.key: e for e in station_status_events(feed("station_status"), "p1").events}["42"]
    assert future.event_time == FEED_TIME
    assert future.payload["event_time_source"] == "feed"
    # Optional counts absent in the source stay null rather than becoming 0.
    assert future.payload["num_ebikes_available"] is None


@pytest.mark.parametrize(
    "station",
    [
        {"num_bikes_available": 1, "num_docks_available": 1},  # no id
        {"station_id": True, "num_bikes_available": 1, "num_docks_available": 1},
        {"station_id": "1", "num_bikes_available": "1", "num_docks_available": 1},
        {"station_id": "1", "num_bikes_available": 1, "num_docks_available": 1, "is_renting": 2},
    ],
)
def test_invalid_status_records_are_rejected(station: dict[str, Any]) -> None:
    result = station_status_events(feed("station_status", {"stations": [station]}), "p1")
    assert (len(result.events), result.rejected) == (0, 1)


def test_numeric_station_ids_become_text() -> None:
    station: JsonObject = {"station_id": 7, "num_bikes_available": 1, "num_docks_available": 2}
    (event,) = station_status_events(feed("station_status", {"stations": [station]}), "p1").events
    assert event.key == "7"
    assert event.payload["last_reported"] is None
    assert event.event_time == FEED_TIME


def test_feed_without_station_list_is_empty() -> None:
    result = station_status_events(feed("station_status", {"oops": 1}), "p1")
    assert (result.events, result.rejected) == ([], 0)


def test_station_information_events() -> None:
    result = station_information_events(feed("station_information"), "p1")
    assert result.rejected == 1  # out-of-range latitude
    first, second = sorted(result.events, key=lambda e: e.key)
    assert first.key == "15" and second.key == "3"
    assert second.payload["name"] == "Métro Mont-Royal (Rivard / du Mont-Royal)"
    assert second.payload["capacity"] == 19
    # No per-station timestamp: the feed's update time is the event time.
    assert second.event_time == FEED_TIME


def test_gbfs3_localised_station_names() -> None:
    station: JsonObject = {
        "station_id": "1",
        "name": [{"text": "Berri-UQAM", "language": "fr"}],
        "lat": 45.5,
        "lon": -73.5,
    }
    (event,) = station_information_events(
        feed("station_information", {"stations": [station]}), "p1"
    ).events
    assert event.payload["name"] == "Berri-UQAM"
    assert event.payload["short_name"] is None


@pytest.mark.parametrize(
    "station",
    [
        "not-an-object",
        {"station_id": "1", "name": "", "lat": 45.5, "lon": -73.5},
        {"station_id": "1", "name": "x", "lat": "45.5", "lon": -73.5},
    ],
)
def test_invalid_information_records_are_rejected(station: Any) -> None:
    result = station_information_events(feed("station_information", {"stations": [station]}), "p1")
    assert (len(result.events), result.rejected) == (0, 1)
