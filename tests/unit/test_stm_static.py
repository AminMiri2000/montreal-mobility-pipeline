from __future__ import annotations

import io
import json
import zipfile
from pathlib import Path

import pyarrow.parquet as pq
import pytest
import requests
import responses

from mobility_pipeline.errors import SourceError
from mobility_pipeline.sources.http import build_session
from mobility_pipeline.sources.stm import StaticRefreshResult, read_manifest, refresh_static_gtfs
from tests.conftest import STM_STATIC_URL, fixed_clock

BOM = "﻿"
TABLES = {
    # BOM on the first header and a quoted field with a comma: both occur in real feeds.
    "routes.txt": f'{BOM}route_id,route_short_name,route_long_name\n24,24,"Sherbrooke, est"\n',
    "trips.txt": "route_id,service_id,trip_id\n24,DEC26,283401234\n",
    "stops.txt": "stop_id,stop_name,stop_lat,stop_lon\n00052,Berri-UQAM,45.5,-73.5\n",
    # Times past 24:00 are valid GTFS (trips running after midnight).
    "stop_times.txt": "trip_id,arrival_time,departure_time,stop_id,stop_sequence\n"
    "283401234,24:05:00,24:05:00,00052,1\n283401234,24:07:30,,00053,2\n",
    "calendar.txt": "service_id,monday,start_date,end_date\nDEC26,1,20261201,20270104\n",
}


def make_zip(version: str | None = "26D", drop: str | None = None) -> bytes:
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        for name, text in TABLES.items():
            if name != drop:
                archive.writestr(name, text)
        if version is not None:
            archive.writestr(
                "feed_info.txt",
                f'feed_publisher_name,feed_version\n"Société de transport de Montréal",{version}\n',
            )
    return buffer.getvalue()


def refresh(root: Path) -> StaticRefreshResult:
    return refresh_static_gtfs(build_session("t", 0), STM_STATIC_URL, root, clock=fixed_clock)


def test_first_download_stores_a_version(rsps: responses.RequestsMock, tmp_path: Path) -> None:
    rsps.get(STM_STATIC_URL, body=make_zip(), headers={"ETag": '"v1"'})
    result = refresh_static_gtfs(build_session("t", 0), STM_STATIC_URL, tmp_path)
    assert (result.version, result.changed) == ("26D", True)
    assert result.tables["stop_times"] == 2
    folder = tmp_path / "version=26D"
    routes = pq.read_table(folder / "routes.parquet").to_pylist()
    assert routes == [
        {"route_id": "24", "route_short_name": "24", "route_long_name": "Sherbrooke, est"}
    ]
    stops = pq.read_table(folder / "stops.parquet")
    assert stops.column("stop_id").to_pylist() == ["00052"]  # leading zeros kept: text
    times = pq.read_table(folder / "stop_times.parquet").to_pylist()
    assert times[0]["arrival_time"] == "24:05:00"
    assert times[1]["departure_time"] is None
    manifest = read_manifest(tmp_path)
    assert manifest["current"] == "26D" and manifest["etag"] == '"v1"'
    assert manifest["versions"]["26D"]["rows"]["trips"] == 1
    assert not any(p.name.startswith(".") for p in tmp_path.iterdir())


def test_unchanged_schedule_costs_one_conditional_request(
    rsps: responses.RequestsMock, tmp_path: Path
) -> None:
    rsps.get(STM_STATIC_URL, body=make_zip(), headers={"ETag": '"v1"', "Last-Modified": "Mon"})
    refresh(tmp_path)
    rsps.replace(responses.GET, STM_STATIC_URL, status=304)
    result = refresh(tmp_path)
    assert (result.changed, result.version) == (False, "26D")
    second = rsps.calls[1].request
    assert second.headers["If-None-Match"] == '"v1"'
    assert second.headers["If-Modified-Since"] == "Mon"


def test_same_content_under_new_etag_is_not_stored_twice(
    rsps: responses.RequestsMock, tmp_path: Path
) -> None:
    rsps.get(STM_STATIC_URL, body=make_zip(), headers={"ETag": '"v1"'})
    refresh(tmp_path)
    rsps.replace(responses.GET, STM_STATIC_URL, body=make_zip(), headers={"ETag": '"v2"'})
    result = refresh(tmp_path)
    assert result.changed is False
    assert read_manifest(tmp_path)["etag"] == '"v2"'


def test_evicted_version_is_downloaded_without_validators(
    rsps: responses.RequestsMock, tmp_path: Path
) -> None:
    (tmp_path / "manifest.json").write_text(json.dumps({"current": "26C", "etag": '"old"'}))
    rsps.get(STM_STATIC_URL, body=make_zip())
    refresh(tmp_path)
    assert "If-None-Match" not in rsps.calls[0].request.headers


def test_without_feed_info_the_version_is_a_content_hash(
    rsps: responses.RequestsMock, tmp_path: Path
) -> None:
    rsps.get(STM_STATIC_URL, body=make_zip(version=None))
    version = refresh(tmp_path).version
    assert isinstance(version, str) and len(version) == 12


@pytest.mark.parametrize(
    "kwargs",
    [
        {"body": make_zip(drop="stop_times.txt")},
        {"body": b"not a zip"},
        {"status": 500},
        {"body": requests.ConnectionError("down")},
    ],
)
def test_failures_raise_source_error(
    rsps: responses.RequestsMock, tmp_path: Path, kwargs: dict[str, object]
) -> None:
    rsps.get(STM_STATIC_URL, **kwargs)
    with pytest.raises(SourceError):
        refresh(tmp_path)
    assert read_manifest(tmp_path)["current"] is None


def test_corrupt_manifest_is_treated_as_empty(tmp_path: Path) -> None:
    (tmp_path / "manifest.json").write_text("[]")
    assert read_manifest(tmp_path) == {"current": None, "versions": {}}
