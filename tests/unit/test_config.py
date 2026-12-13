from __future__ import annotations

from pathlib import Path

import pytest

from mobility_pipeline.config import DEFAULT_BIXI_GBFS_URL, Settings
from mobility_pipeline.errors import ConfigError


def test_defaults_resolve_data_dir_against_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    settings = Settings.from_env({})
    assert settings.bixi_gbfs_url == DEFAULT_BIXI_GBFS_URL
    assert settings.data_dir == (tmp_path / "data").resolve()
    assert settings.landing_dir == settings.data_dir / "landing"


def test_relative_and_absolute_data_dirs_agree(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    relative = Settings.from_env({"PIPELINE_DATA_DIR": "nested/data"})
    absolute = Settings.from_env({"PIPELINE_DATA_DIR": str(tmp_path / "nested" / "data")})
    assert relative.data_dir == absolute.data_dir
    # Moving away later must not change where data goes.
    monkeypatch.chdir(tmp_path.parent)
    assert relative.landing_dir == absolute.landing_dir


def test_env_overrides() -> None:
    settings = Settings.from_env(
        {
            "BIXI_GBFS_URL": "https://example.test/gbfs.json",
            "BIXI_LANGUAGE": "fr",
            "PIPELINE_HTTP_TIMEOUT": "5.5",
            "PIPELINE_HTTP_RETRIES": "0",
        }
    )
    assert (settings.bixi_language, settings.request_timeout, settings.max_retries) == (
        "fr",
        5.5,
        0,
    )


@pytest.mark.parametrize(
    "env",
    [
        {"PIPELINE_HTTP_TIMEOUT": "abc"},
        {"PIPELINE_HTTP_TIMEOUT": "0"},
        {"PIPELINE_HTTP_RETRIES": "11"},
        {"BIXI_GBFS_URL": "ftp://example.test/gbfs.json"},
    ],
)
def test_invalid_values_fail_fast(env: dict[str, str]) -> None:
    with pytest.raises(ConfigError):
        Settings.from_env(env)


def test_empty_values_mean_default() -> None:
    settings = Settings.from_env(
        {"STM_TRIP_UPDATES_URL": "", "STM_API_KEY": "  ", "BIXI_LANGUAGE": ""}
    )
    assert settings.stm_trip_updates_url.startswith("https://api.stm.info/")
    assert settings.bixi_language == "en"
    assert settings.stm_enabled is False


def test_stm_settings_and_secret_hidden_from_repr() -> None:
    settings = Settings.from_env({"STM_API_KEY": "s3cret", "STM_DAILY_BUDGET": "500"})
    assert settings.stm_enabled and settings.stm_daily_budget == 500
    assert "s3cret" not in repr(settings)
    assert settings.reference_dir.name == "reference" and settings.state_dir.name == "state"


@pytest.mark.parametrize(
    "env",
    [{"STM_DAILY_BUDGET": "0"}, {"STM_DAILY_BUDGET": "10001"}, {"STM_TRIP_UPDATES_URL": "ftp://x"}],
)
def test_invalid_stm_values(env: dict[str, str]) -> None:
    with pytest.raises(ConfigError):
        Settings.from_env(env)
