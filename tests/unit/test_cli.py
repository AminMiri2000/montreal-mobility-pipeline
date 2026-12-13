from __future__ import annotations

import json
from pathlib import Path

import pytest
import responses
from click.testing import CliRunner

from mobility_pipeline.cli import main
from tests.conftest import (
    GBFS_URL,
    INFO_URL,
    STATUS_URL,
    STM_KEY,
    STM_STATIC_URL,
    STM_TU_URL,
    STM_VP_URL,
    register_bixi,
    register_stm,
)
from tests.unit.test_stm_static import make_zip


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    return {
        "PIPELINE_DATA_DIR": str(tmp_path / "data"),
        "BIXI_GBFS_URL": GBFS_URL,
        "PIPELINE_HTTP_RETRIES": "0",
        "STM_API_KEY": "",
        "STM_VEHICLE_POSITIONS_URL": STM_VP_URL,
        "STM_TRIP_UPDATES_URL": STM_TU_URL,
        "STM_STATIC_GTFS_URL": STM_STATIC_URL,
    }


@pytest.fixture
def stm_env(env: dict[str, str]) -> dict[str, str]:
    return {**env, "STM_API_KEY": STM_KEY}


def run(env: dict[str, str], *args: str) -> tuple[int, str]:
    result = CliRunner().invoke(main, list(args), env=env)
    return result.exit_code, result.output


def test_poll_bixi_and_summary(rsps: responses.RequestsMock, env: dict[str, str]) -> None:
    register_bixi(rsps)
    code, output = run(env, "poll", "bixi")
    assert code == 0, output
    assert "station_status" in output and "3 events" in output

    code, output = run(env, "landing-summary")
    assert code == 0
    assert "station_status" in output and "station_information" in output


def test_poll_json_report(rsps: responses.RequestsMock, env: dict[str, str]) -> None:
    register_bixi(rsps)
    code, output = run(
        env, "poll", "bixi", "--feed", "station_status", "--poll-id", "gh-1", "--json"
    )
    assert code == 0
    report = json.loads(output)
    assert report["poll_id"] == "gh-1"
    assert report["feeds"][0]["events"] == 3


def test_partial_failure_exits_1(rsps: responses.RequestsMock, env: dict[str, str]) -> None:
    register_bixi(rsps)
    rsps.replace(responses.GET, INFO_URL, status=500)
    code, output = run(env, "poll", "bixi")
    assert code == 1
    assert "FAILED" in output


def test_total_failure_exits_2(rsps: responses.RequestsMock, env: dict[str, str]) -> None:
    register_bixi(rsps)
    rsps.replace(responses.GET, INFO_URL, status=500)
    rsps.replace(responses.GET, STATUS_URL, status=500)
    assert run(env, "poll", "bixi")[0] == 2


def test_bad_poll_id_exits_2(env: dict[str, str]) -> None:
    assert run(env, "poll", "bixi", "--poll-id", "bad id")[0] == 2


def test_bad_configuration_exits_2(env: dict[str, str]) -> None:
    code, output = run({**env, "PIPELINE_HTTP_TIMEOUT": "abc"}, "landing-summary")
    assert code == 2
    assert "Invalid numeric" in output


def test_check_sources(rsps: responses.RequestsMock, env: dict[str, str]) -> None:
    register_bixi(rsps)
    code, output = run(env, "check-sources")
    assert code == 0
    assert "3 feeds published" in output
    assert "station_status" in output and "5 stations" in output
    assert "STM GTFS-realtime: skipped" in output
    assert "STM static GTFS on disk: none yet" in output


def test_check_sources_failure(rsps: responses.RequestsMock, env: dict[str, str]) -> None:
    rsps.get(GBFS_URL, status=404)
    assert run(env, "check-sources")[0] == 2


def test_empty_landing_summary_shows_relative_path(
    env: dict[str, str], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    code, output = run({**env, "PIPELINE_DATA_DIR": "data"}, "landing-summary")
    assert code == 0
    assert "No events landed yet under data/landing" in output


def test_check_sources_with_stm(rsps: responses.RequestsMock, stm_env: dict[str, str]) -> None:
    register_bixi(rsps)
    register_stm(rsps)
    code, output = run(stm_env, "check-sources")
    assert code == 0, output
    assert "vehicle_positions" in output and "2 entities" in output
    assert "STM requests left today: 8998" in output


def test_poll_stm_without_key_is_skipped(env: dict[str, str]) -> None:
    code, output = run(env, "poll", "stm")
    assert code == 0
    assert "skipped (STM_API_KEY is not set)" in output


def test_poll_stm_json(rsps: responses.RequestsMock, stm_env: dict[str, str]) -> None:
    register_stm(rsps)
    code, output = run(stm_env, "poll", "stm", "--json")
    assert code == 0
    assert json.loads(output)["status"] == "ok"


def test_poll_stm_bad_poll_id(stm_env: dict[str, str]) -> None:
    assert run(stm_env, "poll", "stm", "--poll-id", "a b")[0] == 2


def test_poll_all_writes_heartbeat_and_summary(
    rsps: responses.RequestsMock, stm_env: dict[str, str], tmp_path: Path
) -> None:
    register_bixi(rsps)
    register_stm(rsps)
    summary = tmp_path / "summary.md"
    code, output = run(
        stm_env,
        "poll",
        "all",
        "--poll-id",
        "gh-7-1",
        "--runtime",
        "github-actions",
        "--trigger",
        "schedule",
        "--markdown",
        str(summary),
    )
    assert code == 0, output
    text = summary.read_text(encoding="utf-8")
    assert "### Collection: ok" in text and "| stm | trip_updates | 1 | 1 |" in text
    code, output = run(stm_env, "landing-summary")
    assert "heartbeat" in output and "vehicle_position" in output


def test_poll_all_records_heartbeat_when_everything_fails(
    rsps: responses.RequestsMock, env: dict[str, str], tmp_path: Path
) -> None:
    rsps.get(GBFS_URL, status=503)
    summary = tmp_path / "summary.md"
    code, _ = run(env, "poll", "all", "--markdown", str(summary))
    assert code == 2
    assert "skipped: STM_API_KEY is not set" in summary.read_text(encoding="utf-8")
    assert "heartbeat" in run(env, "landing-summary")[1]


def test_poll_all_bad_poll_id(env: dict[str, str]) -> None:
    assert run(env, "poll", "all", "--poll-id", "a/b")[0] == 2


def test_refresh_gtfs(rsps: responses.RequestsMock, env: dict[str, str]) -> None:
    rsps.get(STM_STATIC_URL, body=make_zip(), headers={"ETag": '"v1"'})
    code, output = run(env, "refresh-gtfs")
    assert code == 0, output
    assert "new version stored (current version: 26D)" in output
    assert "stop_times" in output
    rsps.replace(responses.GET, STM_STATIC_URL, status=304)
    assert "unchanged" in run(env, "refresh-gtfs")[1]
    rsps.replace(responses.GET, STM_STATIC_URL, status=500)
    assert run(env, "refresh-gtfs")[0] == 2


def test_archive_cycle(rsps: responses.RequestsMock, env: dict[str, str], tmp_path: Path) -> None:
    from datetime import UTC, datetime

    from mobility_pipeline.events import Event
    from mobility_pipeline.sinks import ParquetLandingSink

    landing = Path(env["PIPELINE_DATA_DIR"]) / "landing"
    old = datetime(2026, 1, 2, 3, tzinfo=UTC)
    ParquetLandingSink(landing).write(
        [
            Event(
                source="bixi",
                entity="station_status",
                key="1",
                event_time=old,
                ingest_time=old,
                poll_id="p1",
            )
        ]
    )
    out = tmp_path / "out"
    code, output = run(env, "archive", "compact", "--out", str(out))
    assert code == 0, output
    result = json.loads(output)
    assert result["days"] == ["2026-01-02"] and result["rows"] == 1
    assert run(env, "archive", "prune", "--keep-days", "1")[1].startswith("pruned 0")
    assert run(env, "archive", "mark", "2026-01-02")[0] == 0
    assert "2026-01-02" in run(env, "archive", "prune", "--keep-days", "1")[1]
    assert json.loads(run(env, "archive", "compact", "--out", str(out))[1])["days"] == []
    assert run(env, "archive", "mark", "yesterday")[0] == 2
