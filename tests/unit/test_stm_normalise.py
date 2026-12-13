from __future__ import annotations

from typing import Any

from mobility_pipeline.events import from_epoch
from mobility_pipeline.sources.stm import (
    RealtimeFeed,
    trip_update_events,
    vehicle_position_events,
)
from tests.conftest import NOW
from tests.stm_feeds import HEADER_TS, add_trip_update, add_vehicle, feed_message


def feed(message: Any, name: str = "vehicle_positions") -> RealtimeFeed:
    header = from_epoch(message.header.timestamp) if message.header.HasField("timestamp") else None
    return RealtimeFeed(
        name=name, header_time=header, message=message, fetched_at=NOW, size_bytes=1
    )


def test_vehicle_positions() -> None:
    message = feed_message()
    add_vehicle(message)
    result = vehicle_position_events(feed(message), "p1")
    (event,) = result.events
    assert (event.source, event.entity, event.key) == ("stm", "vehicle_position", "40123")
    assert event.event_time == from_epoch(HEADER_TS - 20)
    payload = event.payload
    assert payload["route_id"] == "24" and payload["trip_id"] == "283401234"
    assert payload["current_status"] == "IN_TRANSIT_TO"
    assert payload["occupancy_status"] == "MANY_SEATS_AVAILABLE"
    assert payload["trip_schedule_relationship"] == "SCHEDULED"
    assert payload["speed_mps"] is None  # not sent: stays unknown, not 0
    assert payload["event_time_source"] == "vehicle"


def test_vehicle_without_trip_or_timestamp() -> None:
    message = feed_message()
    add_vehicle(message, trip_id=None, timestamp=None)
    (event,) = vehicle_position_events(feed(message), "p1").events
    assert "trip_id" not in event.payload
    assert event.event_time == from_epoch(HEADER_TS)
    assert event.payload["event_time_source"] == "feed"


def test_future_vehicle_clock_falls_back_to_snapshot_time() -> None:
    message = feed_message()
    add_vehicle(message, timestamp=HEADER_TS + 3600)
    (event,) = vehicle_position_events(feed(message), "p1").events
    assert event.payload["event_time_source"] == "feed"


def test_invalid_vehicles_are_rejected() -> None:
    message = feed_message()
    add_vehicle(message, with_position=False)
    add_vehicle(message, vehicle_id="2", lat=95.0)
    add_vehicle(message, vehicle_id="3", lat=0.0, lon=0.0)
    entity = message.entity.add()  # no vehicle id and no entity id
    entity.vehicle.position.latitude = 45.5
    entity.vehicle.position.longitude = -73.6
    result = vehicle_position_events(feed(message), "p1")
    assert (len(result.events), result.rejected) == (0, 4)


def test_vehicle_id_falls_back_to_entity_id() -> None:
    message = feed_message()
    add_vehicle(message, vehicle_id="")
    (event,) = vehicle_position_events(feed(message), "p1").events
    assert event.key == "v-"


def test_trip_updates() -> None:
    message = feed_message()
    add_trip_update(message, stops=3)
    add_trip_update(message, trip_id="")
    result = trip_update_events(feed(message, "trip_updates"), "p1")
    assert result.rejected == 1
    (event,) = result.events
    # Trip ids repeat every service day, so the key includes the date.
    assert event.key == "283401234|20261213"
    stops = event.payload["stop_time_updates"]
    assert isinstance(stops, list) and len(stops) == 3
    first = stops[0]
    assert isinstance(first, dict)
    assert first["arrival_delay_s"] == 95
    assert first["departure_epoch"] is None
    assert first["schedule_relationship"] == "SCHEDULED"
    assert event.payload["vehicle_id"] == "40123"
    assert event.payload["trip_delay_s"] is None


def test_trip_update_without_timestamp_or_vehicle() -> None:
    message = feed_message()
    add_trip_update(message, timestamp=None)
    message.entity[0].trip_update.ClearField("vehicle")
    (event,) = trip_update_events(feed(message, "trip_updates"), "p1").events
    assert event.event_time == from_epoch(HEADER_TS)
    assert event.payload["vehicle_id"] is None
