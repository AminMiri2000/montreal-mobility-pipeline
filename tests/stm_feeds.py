"""Build GTFS-realtime protobuf payloads in code, so fixtures stay readable."""

from __future__ import annotations

from typing import Any

from google.transit import gtfs_realtime_pb2 as pb

HEADER_TS = 1797138330  # 2026-12-13T05:05:30Z


def feed_message(header_ts: int | None = HEADER_TS) -> Any:
    message = pb.FeedMessage()
    message.header.gtfs_realtime_version = "2.0"
    if header_ts is not None:
        message.header.timestamp = header_ts
    return message


def add_vehicle(
    message: Any,
    vehicle_id: str = "40123",
    lat: float = 45.5,
    lon: float = -73.6,
    timestamp: int | None = HEADER_TS - 20,
    trip_id: str | None = "283401234",
    with_position: bool = True,
) -> None:
    entity = message.entity.add()
    entity.id = f"v-{vehicle_id}"
    vehicle = entity.vehicle
    if vehicle_id:
        vehicle.vehicle.id = vehicle_id
    if trip_id:
        vehicle.trip.trip_id = trip_id
        vehicle.trip.route_id = "24"
        vehicle.trip.start_date = "20261213"
        vehicle.trip.schedule_relationship = pb.TripDescriptor.SCHEDULED
    if with_position:
        vehicle.position.latitude = lat
        vehicle.position.longitude = lon
        vehicle.position.bearing = 90.0
    vehicle.current_stop_sequence = 7
    vehicle.current_status = pb.VehiclePosition.IN_TRANSIT_TO
    vehicle.occupancy_status = pb.VehiclePosition.MANY_SEATS_AVAILABLE
    if timestamp is not None:
        vehicle.timestamp = timestamp


def add_trip_update(
    message: Any,
    trip_id: str = "283401234",
    stops: int = 3,
    timestamp: int | None = HEADER_TS - 10,
) -> None:
    entity = message.entity.add()
    entity.id = f"t-{trip_id}"
    update = entity.trip_update
    if trip_id:
        update.trip.trip_id = trip_id
    update.trip.route_id = "24"
    update.trip.start_date = "20261213"
    update.vehicle.id = "40123"
    if timestamp is not None:
        update.timestamp = timestamp
    for index in range(stops):
        stop = update.stop_time_update.add()
        stop.stop_sequence = 8 + index
        stop.stop_id = f"5{index:04d}"
        stop.arrival.time = HEADER_TS + 120 * (index + 1)
        if index == 0:
            stop.arrival.delay = 95
        stop.schedule_relationship = pb.TripUpdate.StopTimeUpdate.SCHEDULED


def vehicle_feed_bytes() -> bytes:
    message = feed_message()
    add_vehicle(message)
    add_vehicle(message, vehicle_id="40999", lat=0.0, lon=0.0)  # rejected: null island
    return bytes(message.SerializeToString())


def trip_feed_bytes() -> bytes:
    message = feed_message()
    add_trip_update(message)
    add_trip_update(message, trip_id="")  # rejected: no trip id
    return bytes(message.SerializeToString())
