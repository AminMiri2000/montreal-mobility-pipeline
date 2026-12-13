"""Turn GTFS-realtime snapshots into `Event`s.

What the source can and cannot tell us:

* **Vehicle positions** carry the vehicle's own GPS timestamp, which is the
  event time. A bus that has not reported since the last poll repeats it and
  is deduplicated downstream.
* **Trip updates are predictions**, not observations: each one lists predicted
  arrival/departure times for the trip's remaining stops. The delay at a stop
  is later estimated from the *last prediction made before the bus reached it*
  (phase 4). At 15-minute polling that prediction can be up to 15 minutes old,
  so the public delay figures are approximations and are labelled as such.
* STM's GTFS-realtime covers **buses only**; the métro is not in these feeds.

Times inside payloads keep GTFS-realtime's native POSIX seconds (``*_epoch``)
to keep large trip-update payloads compact; staging models convert them.
"""

from __future__ import annotations

import logging
from collections.abc import Iterable
from datetime import datetime, timedelta
from typing import Any

from google.transit import gtfs_realtime_pb2

from ...events import Event, JsonObject, JsonValue, from_epoch
from ..records import NormaliseResult, RecordError
from .realtime import RealtimeFeed

logger = logging.getLogger(__name__)

SOURCE = "stm"
VEHICLE_POSITION = "vehicle_position"
TRIP_UPDATE = "trip_update"
MAX_FUTURE_SKEW = timedelta(minutes=5)

_PB = gtfs_realtime_pb2


def _optional(message: Any, name: str) -> Any:
    """Field value if explicitly set, else None (proto2 presence semantics)."""
    return getattr(message, name) if message.HasField(name) else None


def _enum_name(enum_type: Any, message: Any, name: str) -> str | None:
    value = _optional(message, name)
    return None if value is None else str(enum_type.Name(value))


def _event_time(reported: int | None, feed: RealtimeFeed) -> tuple[datetime, str]:
    if reported and reported > 0:
        when = from_epoch(reported)
        if when <= feed.fetched_at + MAX_FUTURE_SKEW:
            return when, "vehicle"
    return feed.snapshot_time, "feed"


def _trip_fields(trip: Any) -> JsonObject:
    return {
        "trip_id": _optional(trip, "trip_id"),
        "route_id": _optional(trip, "route_id"),
        "direction_id": _optional(trip, "direction_id"),
        "start_date": _optional(trip, "start_date"),
        "start_time": _optional(trip, "start_time"),
        "trip_schedule_relationship": _enum_name(
            _PB.TripDescriptor.ScheduleRelationship, trip, "schedule_relationship"
        ),
    }


def _entities(feed: RealtimeFeed, field: str) -> Iterable[Any]:
    return (entity for entity in feed.message.entity if entity.HasField(field))


def _vehicle_payload(entity: Any) -> tuple[str, int | None, JsonObject]:
    vehicle = entity.vehicle
    key = vehicle.vehicle.id if vehicle.HasField("vehicle") and vehicle.vehicle.id else entity.id
    if not key:
        raise RecordError("vehicle position without vehicle id or entity id")
    if not vehicle.HasField("position"):
        raise RecordError(f"vehicle {key} has no position")
    position = vehicle.position
    lat, lon = position.latitude, position.longitude
    if not (-90 <= lat <= 90 and -180 <= lon <= 180) or (lat == 0 and lon == 0):
        raise RecordError(f"vehicle {key} has invalid coordinates {lat}, {lon}")
    payload: JsonObject = {
        "vehicle_id": key,
        **(_trip_fields(vehicle.trip) if vehicle.HasField("trip") else {}),
        "lat": round(lat, 6),
        "lon": round(lon, 6),
        "bearing": _optional(position, "bearing"),
        "speed_mps": _optional(position, "speed"),
        "current_stop_sequence": _optional(vehicle, "current_stop_sequence"),
        "stop_id": _optional(vehicle, "stop_id"),
        "current_status": _enum_name(
            _PB.VehiclePosition.VehicleStopStatus, vehicle, "current_status"
        ),
        "occupancy_status": _enum_name(
            _PB.VehiclePosition.OccupancyStatus, vehicle, "occupancy_status"
        ),
    }
    return key, _optional(vehicle, "timestamp"), payload


def vehicle_position_events(feed: RealtimeFeed, poll_id: str) -> NormaliseResult:
    """One event per bus in a vehicle-positions snapshot."""
    events: list[Event] = []
    rejected = 0
    for entity in _entities(feed, "vehicle"):
        try:
            key, reported, payload = _vehicle_payload(entity)
        except RecordError as exc:
            rejected += 1
            logger.warning("Rejected STM vehicle position: %s", exc)
            continue
        event_time, time_source = _event_time(reported, feed)
        payload["timestamp_epoch"] = reported
        payload["event_time_source"] = time_source
        events.append(
            Event(
                source=SOURCE,
                entity=VEHICLE_POSITION,
                key=key,
                event_time=event_time,
                ingest_time=feed.fetched_at,
                poll_id=poll_id,
                payload=payload,
            )
        )
    return NormaliseResult(events=events, rejected=rejected)


def _stop_time_event(update: Any, name: str) -> tuple[int | None, int | None]:
    if not update.HasField(name):
        return None, None
    event = getattr(update, name)
    return _optional(event, "time"), _optional(event, "delay")


def _stop_updates(trip_update: Any) -> list[JsonValue]:
    stops: list[JsonValue] = []
    for update in trip_update.stop_time_update:
        arrival_time, arrival_delay = _stop_time_event(update, "arrival")
        departure_time, departure_delay = _stop_time_event(update, "departure")
        stops.append(
            {
                "stop_sequence": _optional(update, "stop_sequence"),
                "stop_id": _optional(update, "stop_id"),
                "arrival_epoch": arrival_time,
                "arrival_delay_s": arrival_delay,
                "departure_epoch": departure_time,
                "departure_delay_s": departure_delay,
                "schedule_relationship": _enum_name(
                    _PB.TripUpdate.StopTimeUpdate.ScheduleRelationship,
                    update,
                    "schedule_relationship",
                ),
            }
        )
    return stops


def trip_update_events(feed: RealtimeFeed, poll_id: str) -> NormaliseResult:
    """One event per trip in a trip-updates snapshot, with all stop predictions.

    The key is ``trip_id|start_date``: GTFS reuses a trip id every service day,
    so the id alone would merge Monday's and Tuesday's runs of the same trip.
    """
    events: list[Event] = []
    rejected = 0
    for entity in _entities(feed, "trip_update"):
        trip_update = entity.trip_update
        trip = _trip_fields(trip_update.trip)
        if not trip["trip_id"]:
            rejected += 1
            logger.warning("Rejected STM trip update %r: no trip_id", entity.id)
            continue
        reported = _optional(trip_update, "timestamp")
        event_time, time_source = _event_time(reported, feed)
        vehicle_id = (
            trip_update.vehicle.id
            if trip_update.HasField("vehicle") and trip_update.vehicle.id
            else None
        )
        payload: JsonObject = {
            **trip,
            "vehicle_id": vehicle_id,
            "trip_delay_s": _optional(trip_update, "delay"),
            "timestamp_epoch": reported,
            "event_time_source": time_source,
            "stop_time_updates": _stop_updates(trip_update),
        }
        events.append(
            Event(
                source=SOURCE,
                entity=TRIP_UPDATE,
                key=f"{trip['trip_id']}|{trip['start_date'] or ''}",
                event_time=event_time,
                ingest_time=feed.fetched_at,
                poll_id=poll_id,
                payload=payload,
            )
        )
    return NormaliseResult(events=events, rejected=rejected)
