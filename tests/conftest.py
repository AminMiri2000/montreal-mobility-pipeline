"""Shared fixtures. All HTTP is mocked: the suite never touches the network."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest
import responses

from mobility_pipeline.config import Settings
from mobility_pipeline.sources.bixi import GbfsClient
from mobility_pipeline.sources.http import build_session

FIXTURES = Path(__file__).parent / "fixtures"
GBFS_URL = "https://gbfs.test/gbfs/gbfs.json"
STATUS_URL = "https://gbfs.test/gbfs/en/station_status.json"
INFO_URL = "https://gbfs.test/gbfs/en/station_information.json"
STM_VP_URL = "https://stm.test/gtfs-rt/vehiclePositions"
STM_TU_URL = "https://stm.test/gtfs-rt/tripUpdates"
STM_STATIC_URL = "https://stm.test/gtfs_stm.zip"
STM_KEY = "test-key-123"
# Six seconds after the station_status fixture's last_updated.
NOW = datetime(2026, 12, 13, 5, 5, 40, tzinfo=UTC)


def load_fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def fixed_clock() -> datetime:
    return NOW


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        data_dir=tmp_path / "data",
        bixi_gbfs_url=GBFS_URL,
        max_retries=0,
        stm_api_key=STM_KEY,
        stm_vehicle_positions_url=STM_VP_URL,
        stm_trip_updates_url=STM_TU_URL,
        stm_static_gtfs_url=STM_STATIC_URL,
    )


@pytest.fixture
def rsps() -> Iterator[responses.RequestsMock]:
    # assert_all_requests_are_fired=False: tests register the whole fake feed
    # set even when they only exercise part of it.
    with responses.RequestsMock(assert_all_requests_are_fired=False) as mock:
        yield mock


def register_bixi(rsps: responses.RequestsMock) -> None:
    """Fake BIXI: discovery, station_status and station_information."""
    rsps.get(GBFS_URL, json=load_fixture("bixi/gbfs.json"))
    rsps.get(STATUS_URL, json=load_fixture("bixi/station_status.json"))
    rsps.get(INFO_URL, json=load_fixture("bixi/station_information.json"))


@pytest.fixture
def bixi_client(settings: Settings) -> GbfsClient:
    # No retries: tests that simulate failures should fail immediately.
    session = build_session(settings.user_agent, max_retries=0)
    return GbfsClient(session, GBFS_URL, timeout=5, clock=fixed_clock)


def register_stm(rsps: responses.RequestsMock) -> None:
    """Fake STM realtime: one valid and one invalid entity per feed."""
    from tests.stm_feeds import trip_feed_bytes, vehicle_feed_bytes

    rsps.get(STM_VP_URL, body=vehicle_feed_bytes(), content_type="application/x-protobuf")
    rsps.get(STM_TU_URL, body=trip_feed_bytes(), content_type="application/x-protobuf")
