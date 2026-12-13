"""Parquet landing zone: the raw, append-only record of everything we received.

Layout (Hive-style, so DuckDB and dbt can prune partitions)::

    <root>/source=bixi/entity=station_status/ingest_date=2026-12-13/ingest_hour=05/
        part-<poll_id>.parquet

Design decisions (see docs/adr/0003-landing-zone.md):

* **Partitioned by ingest time, not event time.** The landing zone is the log
  of what arrived when. A late event lands in the current partition instead of
  rewriting an old one, so earlier files never change and incremental readers
  only scan new partitions. Event-time windows are built downstream.
* **One file per poll and entity, named after the poll.** Writing the same
  batch twice (a retried job) replaces the file with identical content instead
  of duplicating it.
* **Atomic writes.** Data goes to a hidden temporary file that is renamed into
  place, so readers and crashes never see half a file.
* **Payload stored as JSON text.** The envelope columns are fixed; source fields
  can be added upstream without breaking the files already written.
"""

from __future__ import annotations

import os
import re
import tempfile
from collections import defaultdict
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from ..errors import SinkError
from ..events import Event
from .base import SinkResult

# Partition values live in the directory names, not in the files: DuckDB's
# hive_partitioning would otherwise see the same column twice.
SCHEMA = pa.schema(
    [
        pa.field("event_id", pa.string(), nullable=False),
        pa.field("key", pa.string(), nullable=False),
        pa.field("event_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("ingest_time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("poll_id", pa.string(), nullable=False),
        pa.field("envelope_version", pa.int16(), nullable=False),
        pa.field("payload", pa.string(), nullable=False),
    ]
)

_TMP_PREFIX = "."
# Partition values become directory names; keep them filesystem-safe everywhere.
_SAFE_SEGMENT = re.compile(r"^[A-Za-z0-9_.-]+$")


def partition_dir(source: str, entity: str, ingest_time: datetime) -> Path:
    """Relative directory of the partition an event lands in."""
    for name, value in (("source", source), ("entity", entity)):
        if not _SAFE_SEGMENT.match(value):
            raise SinkError(f"{name} {value!r} is not safe to use in a path")
    return Path(
        f"source={source}",
        f"entity={entity}",
        f"ingest_date={ingest_time:%Y-%m-%d}",
        f"ingest_hour={ingest_time:%H}",
    )


class ParquetLandingSink:
    """Writes event batches as Parquet files under a root directory."""

    def __init__(self, root: Path) -> None:
        # Resolve once: a relative root behaves exactly like an absolute one,
        # whatever the working directory is when files are later written.
        self.root = Path(root).resolve()

    def write(self, events: Sequence[Event]) -> SinkResult:
        groups: dict[tuple[Path, str], list[Event]] = defaultdict(list)
        for event in events:
            folder = partition_dir(event.source, event.entity, event.ingest_time)
            groups[(folder, event.poll_id)].append(event)

        locations = [
            self._write_file(folder, poll_id, batch) for (folder, poll_id), batch in groups.items()
        ]
        return SinkResult(events_written=len(events), locations=sorted(locations))

    def _write_file(self, folder: Path, poll_id: str, events: list[Event]) -> str:
        if not _SAFE_SEGMENT.match(poll_id):
            raise SinkError(f"poll_id {poll_id!r} is not safe to use in a file name")
        target = self.root / folder / f"part-{poll_id}.parquet"
        table = pa.Table.from_pylist(
            [_row(event) for event in sorted(events, key=lambda e: (e.key, e.event_time))],
            schema=SCHEMA,
        )
        try:
            target.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(
                dir=target.parent, prefix=f"{_TMP_PREFIX}{target.name}.", suffix=".tmp"
            )
            os.close(fd)
            try:
                pq.write_table(table, tmp_name, compression="zstd")
                os.replace(tmp_name, target)
            except BaseException:
                # Any failure, including Ctrl-C, discards the partial file.
                Path(tmp_name).unlink(missing_ok=True)
                raise
        except OSError as exc:
            raise SinkError(f"Could not write {target}: {exc}") from exc
        return target.relative_to(self.root).as_posix()


def _row(event: Event) -> dict[str, object]:
    record = event.to_record()
    return {name: record[name] for name in SCHEMA.names}


def read_landing(root: Path) -> pa.Table:
    """Read every landing file (with partition columns) into one table.

    Meant for inspection and tests; the warehouse reads the files directly.
    """
    import pyarrow.dataset as ds

    root = Path(root).resolve()
    if not root.is_dir():
        return SCHEMA.empty_table()
    files = [
        path.as_posix()
        for path in sorted(root.rglob("*.parquet"))
        if not path.name.startswith(_TMP_PREFIX)
    ]
    if not files:
        return SCHEMA.empty_table()
    dataset = ds.dataset(
        files, format="parquet", partitioning="hive", partition_base_dir=root.as_posix()
    )
    return dataset.to_table()
