"""STM static GTFS: download when changed, keep every version, convert to Parquet.

Delays are "predicted or actual time minus *scheduled* time", so each
realtime observation must be compared with the schedule that was in force
then, not with today's. STM publishes a new schedule several times a year at
one fixed URL, so this module keeps each version under its own folder::

    <reference>/stm_gtfs/version=<id>/<table>.parquet
    <reference>/stm_gtfs/manifest.json

The zip is about 72 MB (about 360 MB unzipped), so it is fetched with a
conditional request (ETag / Last-Modified): an unchanged schedule costs one
small 304 response, which is why this can run on every micro-batch.

Every column is stored as text. GTFS ids look numeric but are labels (leading
zeros matter), and times can exceed 24:00:00 for trips past midnight. Typing
happens in dbt, where those rules are explicit.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import logging
import os
import re
import tempfile
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq
import requests

from ...errors import SourceError
from ...events import Clock, utc_now

logger = logging.getLogger(__name__)

# Tables the models need. shapes.txt (route geometry) is large and only used
# for drawing; the dashboard will get it from here when phase 6 needs it.
TABLES = (
    "agency",
    "calendar",
    "calendar_dates",
    "feed_info",
    "routes",
    "stop_times",
    "stops",
    "trips",
)
_SAFE_VERSION = re.compile(r"[^A-Za-z0-9_.-]")
_CHUNK = 1 << 20


@dataclass(frozen=True)
class StaticRefreshResult:
    """Outcome of one refresh attempt."""

    version: str | None
    changed: bool
    tables: dict[str, int]  # table -> row count (only for a newly stored version)


def _manifest_path(root: Path) -> Path:
    return root / "manifest.json"


def read_manifest(root: Path) -> dict[str, Any]:
    """The manifest, or an empty one if none was written yet."""
    try:
        manifest = json.loads(_manifest_path(root).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {"current": None, "versions": {}}
    return manifest if isinstance(manifest, dict) else {"current": None, "versions": {}}


def _write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=path.parent, prefix=".manifest.", suffix=".tmp")
    with os.fdopen(fd, "w", encoding="utf-8") as handle:
        json.dump(value, handle, indent=2, sort_keys=True)
    os.replace(tmp, path)


def refresh_static_gtfs(
    session: requests.Session,
    url: str,
    root: Path,
    timeout: float = 120.0,
    clock: Clock = utc_now,
) -> StaticRefreshResult:
    """Download the schedule if it changed and store it as a new version."""
    root = Path(root).resolve()
    manifest = read_manifest(root)
    headers = {}
    # Only trust the validators if the version they describe is still on disk
    # (e.g. after a cache eviction we must download again).
    current = manifest.get("current")
    if current and (root / f"version={current}").is_dir():
        if manifest.get("etag"):
            headers["If-None-Match"] = str(manifest["etag"])
        if manifest.get("last_modified"):
            headers["If-Modified-Since"] = str(manifest["last_modified"])

    try:
        response = session.get(url, headers=headers, timeout=timeout, stream=True)
    except requests.RequestException as exc:
        raise SourceError(f"Static GTFS download failed: {exc}") from exc
    with response:
        if response.status_code == 304:
            logger.info("Static GTFS unchanged (version %s)", current)
            return StaticRefreshResult(version=current, changed=False, tables={})
        if not response.ok:
            raise SourceError(f"Static GTFS returned HTTP {response.status_code}")
        root.mkdir(parents=True, exist_ok=True)
        fd, zip_name = tempfile.mkstemp(dir=root, prefix=".gtfs.", suffix=".zip")
        digest = hashlib.sha256()
        try:
            with os.fdopen(fd, "wb") as handle:
                for chunk in response.iter_content(_CHUNK):
                    digest.update(chunk)
                    handle.write(chunk)
            result = _store_version(Path(zip_name), digest.hexdigest(), root, manifest, clock)
        except (OSError, zipfile.BadZipFile, pa.ArrowException) as exc:
            raise SourceError(f"Static GTFS could not be stored: {exc}") from exc
        finally:
            Path(zip_name).unlink(missing_ok=True)

    manifest["etag"] = response.headers.get("ETag")
    manifest["last_modified"] = response.headers.get("Last-Modified")
    manifest["current"] = result.version
    _write_json(_manifest_path(root), manifest)
    return result


def _store_version(
    zip_path: Path, sha256: str, root: Path, manifest: dict[str, Any], clock: Clock
) -> StaticRefreshResult:
    with zipfile.ZipFile(zip_path) as archive:
        members = {Path(name).stem.lower(): name for name in archive.namelist()}
        missing = sorted({"routes", "stop_times", "stops", "trips"} - members.keys())
        if missing:
            raise SourceError(f"Static GTFS lacks required tables: {', '.join(missing)}")
        version = _version_id(archive, members, sha256)
        folder = root / f"version={version}"
        if folder.is_dir():
            logger.info("Static GTFS version %s already stored", version)
            return StaticRefreshResult(version=version, changed=False, tables={})
        staging = Path(tempfile.mkdtemp(dir=root, prefix=".version."))
        counts = {
            table: _csv_to_parquet(archive, members[table], staging / f"{table}.parquet")
            for table in TABLES
            if table in members
        }
    os.replace(staging, folder)
    manifest.setdefault("versions", {})[version] = {
        "sha256": sha256,
        "downloaded_at": clock().isoformat(),
        "rows": counts,
    }
    logger.info("Stored static GTFS version %s (%s stop_times)", version, counts.get("stop_times"))
    return StaticRefreshResult(version=version, changed=True, tables=counts)


def _version_id(archive: zipfile.ZipFile, members: dict[str, str], sha256: str) -> str:
    """feed_info.feed_version when published, else a content hash."""
    if "feed_info" in members:
        with archive.open(members["feed_info"]) as raw:
            info = next(csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8-sig")), {})
        version = _SAFE_VERSION.sub("_", (info.get("feed_version") or "").strip())
        if version:
            return version
    return sha256[:12]


def _csv_to_parquet(archive: zipfile.ZipFile, member: str, target: Path) -> int:
    """Stream one CSV member into Parquet with every column as text."""
    with archive.open(member) as raw:
        columns = [
            name.strip() for name in next(csv.reader(io.TextIOWrapper(raw, encoding="utf-8-sig")))
        ]
    convert = pacsv.ConvertOptions(
        column_types={name: pa.string() for name in columns},
        strings_can_be_null=True,  # empty optional fields become NULL, not ""
    )
    rows = 0
    with archive.open(member) as raw:
        reader = pacsv.open_csv(
            raw,
            # Names come from the header parsed above (BOM removed), so skip
            # the file's own header row.
            read_options=pacsv.ReadOptions(column_names=columns, skip_rows=1, block_size=8 << 20),
            convert_options=convert,
        )
        with pq.ParquetWriter(target, reader.schema, compression="zstd") as writer:
            for batch in reader:
                writer.write_batch(batch)
                rows += batch.num_rows
    return rows
