from __future__ import annotations

from datetime import timedelta
from pathlib import Path

import pytest
import responses

from mobility_pipeline.errors import PipelineError
from mobility_pipeline.ingest import (
    FeedReport,
    PollReport,
    heartbeat_event,
    overall_status,
    poll_stm,
)
from mobility_pipeline.quota import RequestBudget
from mobility_pipeline.sinks import ParquetLandingSink, read_landing
from mobility_pipeline.sources.http import build_session
from mobility_pipeline.sources.stm import TRIP_UPDATES, VEHICLE_POSITIONS, GtfsRealtimeClient
from tests.conftest import NOW, STM_KEY, STM_TU_URL, STM_VP_URL, fixed_clock, register_stm


def report(source: str, *errors: str | None, skipped: str | None = None) -> PollReport:
    feeds = [FeedReport(feed=f"f{i}", events=1, error=e) for i, e in enumerate(errors)]
    return PollReport(source=source, poll_id="p", started_at=NOW, feeds=feeds, skipped=skipped)


@pytest.mark.parametrize(
    ("reports", "expected"),
    [
        ([report("a", None), report("b", None)], "ok"),
        ([report("a", None), report("b", skipped="no key")], "ok"),
        ([report("a", None, "x")], "partial"),
        ([report("a", "x"), report("b", None)], "partial"),
        ([report("a", "x"), report("b", "y")], "failed"),
        ([report("b", skipped="no key")], "skipped"),
    ],
)
def test_overall_status(reports: list[PollReport], expected: str) -> None:
    assert overall_status(reports) == expected


def test_heartbeat_event() -> None:
    reports = [report("bixi", None, "boom"), report("stm", skipped="no key")]
    event = heartbeat_event(
        reports, "gh-1", "github-actions", "schedule", NOW, NOW + timedelta(seconds=42)
    )
    assert (event.source, event.entity, event.key) == ("pipeline", "heartbeat", "github-actions")
    assert event.event_time == NOW
    payload = event.payload
    assert payload["status"] == "partial" and payload["duration_s"] == 42
    sources = payload["sources"]
    assert isinstance(sources, list) and len(sources) == 2


def stm_client(tmp_path: Path) -> GtfsRealtimeClient:
    budget = RequestBudget(tmp_path / "budget.json", 100, clock=fixed_clock)
    urls = {VEHICLE_POSITIONS: STM_VP_URL, TRIP_UPDATES: STM_TU_URL}
    return GtfsRealtimeClient(build_session("t", 0), STM_KEY, urls, budget, clock=fixed_clock)


def test_poll_stm_writes_both_feeds(rsps: responses.RequestsMock, tmp_path: Path) -> None:
    register_stm(rsps)
    result = poll_stm(stm_client(tmp_path), ParquetLandingSink(tmp_path / "l"), clock=fixed_clock)
    assert result.status == "ok"
    assert [(f.feed, f.events, f.rejected) for f in result.feeds] == [
        ("vehicle_positions", 1, 1),
        ("trip_updates", 1, 1),
    ]
    assert read_landing(tmp_path / "l").num_rows == 2


def test_poll_stm_without_key_is_skipped(tmp_path: Path) -> None:
    result = poll_stm(None, ParquetLandingSink(tmp_path), clock=fixed_clock)
    assert result.status == "skipped" and result.feeds == []


def test_poll_stm_unknown_feed(tmp_path: Path) -> None:
    with pytest.raises(PipelineError, match="Unknown STM"):
        poll_stm(None, ParquetLandingSink(tmp_path), feeds=["alerts"])
