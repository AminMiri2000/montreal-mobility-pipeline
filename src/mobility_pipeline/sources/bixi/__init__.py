"""BIXI Montréal bike-share, via its public GBFS feed (no key needed).

Data licence: CC BY 4.0, attribution to BIXI Montréal.
"""

from ..records import NormaliseResult
from .gbfs import GbfsClient, GbfsFeed
from .normalise import (
    SOURCE,
    STATION_INFORMATION,
    STATION_STATUS,
    station_information_events,
    station_status_events,
)

__all__ = [
    "SOURCE",
    "STATION_INFORMATION",
    "STATION_STATUS",
    "GbfsClient",
    "GbfsFeed",
    "NormaliseResult",
    "station_information_events",
    "station_status_events",
]
