from __future__ import annotations

from pathlib import Path

import pytest
import responses

from mobility_pipeline.errors import ConfigError, SourceError
from mobility_pipeline.quota import BudgetExhaustedError, RequestBudget
from mobility_pipeline.sources.http import build_session
from mobility_pipeline.sources.stm import TRIP_UPDATES, VEHICLE_POSITIONS, GtfsRealtimeClient
from tests.conftest import NOW, STM_KEY, STM_TU_URL, STM_VP_URL, fixed_clock, register_stm
from tests.stm_feeds import HEADER_TS, feed_message


def client(tmp_path: Path, limit: int = 100) -> GtfsRealtimeClient:
    budget = RequestBudget(tmp_path / "budget.json", limit, clock=fixed_clock)
    urls = {VEHICLE_POSITIONS: STM_VP_URL, TRIP_UPDATES: STM_TU_URL}
    return GtfsRealtimeClient(build_session("t", 0), STM_KEY, urls, budget, clock=fixed_clock)


def test_fetch_sends_key_in_header_and_spends_budget(
    rsps: responses.RequestsMock, tmp_path: Path
) -> None:
    register_stm(rsps)
    stm = client(tmp_path)
    feed = stm.fetch(VEHICLE_POSITIONS)
    request = rsps.calls[0].request
    assert request.headers["apiKey"] == STM_KEY
    assert STM_KEY not in (request.url or "")
    assert feed.header_time is not None and int(feed.header_time.timestamp()) == HEADER_TS
    assert feed.fetched_at == NOW
    assert feed.size_bytes > 0 and len(feed.message.entity) == 2
    assert RequestBudget(tmp_path / "budget.json", 100, clock=fixed_clock).used_today() == 1


def test_missing_header_time_falls_back_to_receive_time(
    rsps: responses.RequestsMock, tmp_path: Path
) -> None:
    rsps.get(STM_VP_URL, body=feed_message(header_ts=None).SerializeToString())
    feed = client(tmp_path).fetch(VEHICLE_POSITIONS)
    assert feed.header_time is None and feed.snapshot_time == NOW


def test_budget_is_checked_before_requesting(rsps: responses.RequestsMock, tmp_path: Path) -> None:
    register_stm(rsps)
    stm = client(tmp_path, limit=1)
    stm.fetch(VEHICLE_POSITIONS)
    with pytest.raises(BudgetExhaustedError):
        stm.fetch(TRIP_UPDATES)
    assert len(rsps.calls) == 1


def test_invalid_protobuf(rsps: responses.RequestsMock, tmp_path: Path) -> None:
    rsps.get(STM_VP_URL, body=b"\xff\xff\xff not protobuf")
    with pytest.raises(SourceError, match="not a valid GTFS-realtime"):
        client(tmp_path).fetch(VEHICLE_POSITIONS)


def test_rejected_key(rsps: responses.RequestsMock, tmp_path: Path) -> None:
    rsps.get(STM_VP_URL, status=401, body="invalid key")
    with pytest.raises(SourceError, match="401"):
        client(tmp_path).fetch(VEHICLE_POSITIONS)


def test_unknown_feed_and_missing_key(tmp_path: Path) -> None:
    with pytest.raises(SourceError, match="Unknown"):
        client(tmp_path).fetch("alerts")
    budget = RequestBudget(tmp_path / "b.json", 1)
    with pytest.raises(ConfigError, match="STM_API_KEY"):
        GtfsRealtimeClient(build_session("t", 0), "", {}, budget)
