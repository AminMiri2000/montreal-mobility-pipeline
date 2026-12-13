"""The Makefile's portable helper (scripts/dev.py) is part of the product."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path
from types import ModuleType

import pytest

ROOT = Path(__file__).resolve().parents[2]


def load_dev() -> ModuleType:
    spec = importlib.util.spec_from_file_location("dev", ROOT / "scripts" / "dev.py")
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


dev = load_dev()


def make_data(root: Path) -> None:
    (root / "data" / "landing" / "x").mkdir(parents=True)
    (root / "data" / "warehouse.duckdb").write_text("x")


def test_help_lists_documented_targets(capsys: pytest.CaptureFixture[str]) -> None:
    dev.print_help(ROOT / "Makefile")
    output = capsys.readouterr().out
    assert "poll-bixi" in output and "clean" in output


def test_clean_asks_and_respects_no(tmp_path: Path) -> None:
    make_data(tmp_path)
    assert dev.clean(tmp_path, ask=lambda _: "n") == 1
    assert (tmp_path / "data" / "landing").exists()


def test_clean_without_terminal_never_deletes(tmp_path: Path) -> None:
    make_data(tmp_path)

    def no_terminal(_: str) -> str:
        raise EOFError

    assert dev.clean(tmp_path, ask=no_terminal) == 1
    assert (tmp_path / "data" / "warehouse.duckdb").exists()


@pytest.mark.parametrize("assume_yes", [True, False])
def test_clean_deletes_after_confirmation(tmp_path: Path, assume_yes: bool) -> None:
    make_data(tmp_path)
    assert dev.clean(tmp_path, assume_yes=assume_yes, ask=lambda _: "y") == 0
    assert not (tmp_path / "data" / "landing").exists()
    assert not (tmp_path / "data" / "warehouse.duckdb").exists()


def test_clean_with_nothing_to_do(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert dev.clean(tmp_path) == 0
    assert "nothing to clean" in capsys.readouterr().out


def test_check_python_accepts_running_interpreter(tmp_path: Path) -> None:
    # CI runs 3.11-3.13, all supported.
    assert dev.check_python(tmp_path) == 0


def test_check_python_rejects_unsupported_venv(tmp_path: Path) -> None:
    (tmp_path / ".venv").mkdir()
    (tmp_path / ".venv" / "pyvenv.cfg").write_text("version = 3.14.0\n")
    assert dev.check_python(tmp_path) == 1


def test_clean_venv(tmp_path: Path) -> None:
    assert dev.clean_venv(tmp_path) == 0  # nothing there
    (tmp_path / ".venv" / "lib").mkdir(parents=True)
    assert dev.clean_venv(tmp_path) == 0
    assert not (tmp_path / ".venv").exists()


def test_main_dispatch(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    assert dev.main(["clean", "--yes"]) == 0
    assert dev.main(["bogus"]) == 2
    assert sys.version_info >= (3, 11)
