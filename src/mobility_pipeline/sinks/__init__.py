"""Event destinations. Today the Parquet landing zone; a Redpanda topic in phase 3."""

from .base import EventSink, SinkResult
from .landing import ParquetLandingSink, read_landing

__all__ = ["EventSink", "ParquetLandingSink", "SinkResult", "read_landing"]
