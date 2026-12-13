from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from mobility_pipeline.archive import ArchiveState, compact_day, pending_days, prune
from mobility_pipeline.errors import PipelineError
from mobility_pipeline.events import Event
from mobility_pipeline.sinks import ParquetLandingSink

D1, D2, D3 = date(2026, 12, 11), date(2026, 12, 12), date(2026, 12, 13)


def land(root: Path, day: date, poll_id: str, keys: tuple[str, ...] = ("2", "1")) -> None:
    when = datetime(day.year, day.month, day.day, 5, tzinfo=UTC)
    ParquetLandingSink(root).write(
        [
            Event(
                source="bixi",
                entity="station_status",
                key=key,
                event_time=when,
                ingest_time=when,
                poll_id=poll_id,
            )
            for key in keys
        ]
        + [
            Event(
                source="stm",
                entity="vehicle_position",
                key="v1",
                event_time=when,
                ingest_time=when,
                poll_id=poll_id,
            )
        ]
    )


@pytest.fixture
def landing(tmp_path: Path) -> Path:
    root = tmp_path / "landing"
    for day in (D1, D2, D3):
        land(root, day, f"p{day.day}a")
        land(root, day, f"p{day.day}b")
    (root / "source=bixi" / "entity=station_status" / "ingest_date=not-a-date").mkdir()
    return root


def test_pending_days_excludes_today_and_archived(landing: Path, tmp_path: Path) -> None:
    state = ArchiveState(tmp_path / "state" / "archive.json")
    assert pending_days(landing, state, today=D3) == [D1, D2]
    state.mark({D1})
    assert pending_days(landing, state, today=D3) == [D2]
    assert state.archived() == {D1}


def test_compact_day_merges_polls_per_entity(landing: Path, tmp_path: Path) -> None:
    files = compact_day(landing, D1, tmp_path / "out")
    names = sorted(f.path.name for f in files)
    assert names == [
        "bixi.station_status.2026-12-11.parquet",
        "stm.vehicle_position.2026-12-11.parquet",
    ]
    bixi = next(f for f in files if f.source == "bixi")
    assert bixi.rows == 4
    table = pq.read_table(bixi.path)
    assert table.column("key").to_pylist() == ["1", "1", "2", "2"]  # sorted by time, key


def test_compact_missing_day(landing: Path, tmp_path: Path) -> None:
    with pytest.raises(PipelineError, match="No landing files"):
        compact_day(landing, date(2026, 1, 1), tmp_path / "out")


def test_prune_only_removes_archived_days_beyond_retention(landing: Path, tmp_path: Path) -> None:
    state = ArchiveState(tmp_path / "archive.json")
    # Nothing archived yet: nothing may be deleted, however old.
    assert prune(landing, state, today=D3, keep_days=1) == []
    state.mark({D1, D2})
    assert prune(landing, state, today=D3, keep_days=1) == [D1]
    assert not list(landing.glob("source=*/entity=*/ingest_date=2026-12-11"))
    assert list(landing.glob("source=*/entity=*/ingest_date=2026-12-12"))
    with pytest.raises(PipelineError):
        prune(landing, state, today=D3, keep_days=0)


def test_corrupt_state_means_nothing_archived(tmp_path: Path) -> None:
    path = tmp_path / "archive.json"
    path.write_text("{oops")
    assert ArchiveState(path).archived() == set()
