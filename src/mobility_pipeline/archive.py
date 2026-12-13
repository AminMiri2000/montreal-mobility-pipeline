"""Daily archive of the landing zone, and pruning of what is archived.

The CI micro-batch keeps the landing zone in the GitHub Actions cache, which is
fast but not durable (unused entries are evicted after 7 days, and the
repository's caches are capped in size). So once a UTC day is complete, its
many small per-poll files are compacted into one Parquet file per source and
entity, which the workflow uploads as release assets: free, durable, and
downloadable by anyone. Only days recorded as archived are ever pruned from
the hot landing zone, so a failed upload can never lose data.

Archive file name: ``<source>.<entity>.<YYYY-MM-DD>.parquet`` (by ingest date).
"""

from __future__ import annotations

import json
import os
import shutil
import tempfile
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .errors import PipelineError
from .sinks.landing import SCHEMA

_TMP_PREFIX = "."


@dataclass(frozen=True)
class ArchiveFile:
    """One compacted file ready for upload."""

    source: str
    entity: str
    day: date
    path: Path
    rows: int


class ArchiveState:
    """Which ingest days have been uploaded, persisted as a small JSON file."""

    def __init__(self, path: Path) -> None:
        self.path = Path(path).resolve()

    def archived(self) -> set[date]:
        try:
            raw = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return set()
        days = raw.get("archived", []) if isinstance(raw, dict) else []
        return {date.fromisoformat(day) for day in days if isinstance(day, str)}

    def mark(self, days: set[date]) -> None:
        merged = sorted(self.archived() | days)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".archive.", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump({"archived": [day.isoformat() for day in merged]}, handle, indent=2)
        os.replace(tmp, self.path)


def _day_dirs(landing_root: Path) -> dict[date, list[Path]]:
    """ingest_date -> partition folders (one per source/entity) holding that day."""
    days: dict[date, list[Path]] = {}
    for folder in sorted(Path(landing_root).glob("source=*/entity=*/ingest_date=*")):
        try:
            day = date.fromisoformat(folder.name.removeprefix("ingest_date="))
        except ValueError:
            continue
        days.setdefault(day, []).append(folder)
    return days


def pending_days(landing_root: Path, state: ArchiveState, today: date) -> list[date]:
    """Complete days (before `today`, UTC) present in the landing zone but not archived."""
    done = state.archived()
    return sorted(day for day in _day_dirs(landing_root) if day < today and day not in done)


def compact_day(landing_root: Path, day: date, out_dir: Path) -> list[ArchiveFile]:
    """Merge one day's per-poll files into one file per source and entity."""
    out_dir = Path(out_dir).resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    files: list[ArchiveFile] = []
    for folder in _day_dirs(landing_root).get(day, []):
        source = folder.parent.parent.name.removeprefix("source=")
        entity = folder.parent.name.removeprefix("entity=")
        parts = sorted(p for p in folder.rglob("*.parquet") if not p.name.startswith(_TMP_PREFIX))
        if not parts:
            continue
        table = pa.concat_tables([pq.read_table(part, schema=SCHEMA) for part in parts])
        # Sorted by time and key, compressed together: much smaller than the
        # sum of the per-poll files, and fast to scan by time range.
        table = table.take(
            pc.sort_indices(table, [("event_time", "ascending"), ("key", "ascending")])
        )
        target = out_dir / f"{source}.{entity}.{day.isoformat()}.parquet"
        pq.write_table(table, target, compression="zstd", compression_level=9)
        files.append(ArchiveFile(source, entity, day, target, table.num_rows))
    if not files:
        raise PipelineError(f"No landing files for {day.isoformat()}")
    return files


def prune(landing_root: Path, state: ArchiveState, today: date, keep_days: int) -> list[date]:
    """Delete archived days older than `keep_days` from the landing zone.

    Recent days stay even when archived, so incremental models can look back
    over late-arriving events without downloading archives.
    """
    if keep_days < 1:
        raise PipelineError("keep_days must be at least 1")
    cutoff = today - timedelta(days=keep_days)
    archived = state.archived()
    removed: list[date] = []
    for day, folders in sorted(_day_dirs(landing_root).items()):
        if day < cutoff and day in archived:
            for folder in folders:
                shutil.rmtree(folder)
            removed.append(day)
    return removed
