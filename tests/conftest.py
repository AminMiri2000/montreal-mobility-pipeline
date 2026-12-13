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
# Six seconds after the station_status fixture's last_updated.
NOW = datetime(2026, 12, 13, 5, 5, 40, tzinfo=UTC)


def load_fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def fixed_clock() -> datetime:
    return NOW


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(data_dir=tmp_path / "data", bixi_gbfs_url=GBFS_URL, max_retries=0)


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
