from __future__ import annotations

import json
from pathlib import Path

import pytest
import responses
from click.testing import CliRunner

from mobility_pipeline.cli import main
from tests.conftest import GBFS_URL, INFO_URL, STATUS_URL, register_bixi


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    return {
        "PIPELINE_DATA_DIR": str(tmp_path / "data"),
        "BIXI_GBFS_URL": GBFS_URL,
        "PIPELINE_HTTP_RETRIES": "0",
    }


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
