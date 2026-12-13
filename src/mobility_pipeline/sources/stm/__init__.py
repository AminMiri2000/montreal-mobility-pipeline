"""STM (Société de transport de Montréal) buses.

Realtime: GTFS-realtime v2, behind a free developer key sent in the ``apiKey``
header, limited to 10,000 requests per day per developer.
Schedule: public static GTFS zip.
Data licence: CC BY 4.0, attribution to the Société de transport de Montréal.
"""

from .normalise import (
    SOURCE,
    TRIP_UPDATE,
    VEHICLE_POSITION,
    trip_update_events,
    vehicle_position_events,
)
from .realtime import TRIP_UPDATES, VEHICLE_POSITIONS, GtfsRealtimeClient, RealtimeFeed
from .static import StaticRefreshResult, read_manifest, refresh_static_gtfs

__all__ = [
    "SOURCE",
    "TRIP_UPDATE",
    "TRIP_UPDATES",
    "VEHICLE_POSITION",
    "VEHICLE_POSITIONS",
    "GtfsRealtimeClient",
    "RealtimeFeed",
    "StaticRefreshResult",
    "read_manifest",
    "refresh_static_gtfs",
    "trip_update_events",
    "vehicle_position_events",
]
