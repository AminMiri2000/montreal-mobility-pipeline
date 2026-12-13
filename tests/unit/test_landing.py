from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from mobility_pipeline.errors import SinkError
from mobility_pipeline.events import Event
from mobility_pipeline.sinks import ParquetLandingSink, read_landing
from mobility_pipeline.sinks.landing import partition_dir

INGEST = datetime(2026, 12, 13, 5, 5, 40, tzinfo=UTC)


def events(
    poll_id: str = "p1", keys: tuple[str, ...] = ("3", "15"), entity: str = "station_status"
) -> list[Event]:
    return [
        Event(
            source="bixi",
            entity=entity,
            key=key,
            event_time=INGEST - timedelta(seconds=10),
            ingest_time=INGEST,
            poll_id=poll_id,
            payload={"num_bikes_available": int(key)},
        )
        for key in keys
    ]


def test_partition_dir_uses_ingest_time() -> None:
    assert partition_dir("bixi", "station_status", INGEST).as_posix() == (
        "source=bixi/entity=station_status/ingest_date=2026-12-13/ingest_hour=05"
    )


def test_write_then_read_back(tmp_path: Path) -> None:
    sink = ParquetLandingSink(tmp_path / "landing")
    result = sink.write(events() + events(entity="station_information", keys=("3",)))
    assert result.events_written == 3
    assert result.locations == [
        "source=bixi/entity=station_information/ingest_date=2026-12-13/ingest_hour=05/part-p1.parquet",
        "source=bixi/entity=station_status/ingest_date=2026-12-13/ingest_hour=05/part-p1.parquet",
    ]
    table = read_landing(tmp_path / "landing")
    assert table.num_rows == 3
    rows = table.to_pylist()
    assert {row["entity"] for row in rows} == {"station_status", "station_information"}
    assert all(row["event_time"].tzinfo is not None for row in rows)
    # Files carry only the envelope; partition columns live in the path.
    file_schema = pq.read_schema(tmp_path / "landing" / result.locations[1])
    assert "source" not in file_schema.names and "payload" in file_schema.names


def test_rewriting_a_poll_is_idempotent(tmp_path: Path) -> None:
    sink = ParquetLandingSink(tmp_path)
    sink.write(events("p1"))
    sink.write(events("p1"))  # e.g. a retried CI job reusing its run id
    assert read_landing(tmp_path).num_rows == 2
    sink.write(events("p2"))  # a genuinely new poll is a new file
    assert read_landing(tmp_path).num_rows == 4
    leftovers = [p for p in tmp_path.rglob("*") if p.name.startswith(".")]
    assert leftovers == []


def test_relative_root_behaves_like_absolute(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    relative = ParquetLandingSink(Path("landing"))
    monkeypatch.chdir(tmp_path.parent)  # a later cwd change must not matter
    relative.write(events())
    assert ParquetLandingSink(tmp_path / "landing").root == relative.root
    assert read_landing(tmp_path / "landing").num_rows == 2


@pytest.mark.parametrize(
    ("source", "entity", "poll_id"),
    [("../bixi", "station_status", "p1"), ("bixi", "a/b", "p1"), ("bixi", "station_status", "p 1")],
)
def test_unsafe_path_segments_are_refused(
    tmp_path: Path, source: str, entity: str, poll_id: str
) -> None:
    event = Event(
        source=source,
        entity=entity,
        key="1",
        event_time=INGEST,
        ingest_time=INGEST,
        poll_id=poll_id,
    )
    with pytest.raises(SinkError):
        ParquetLandingSink(tmp_path).write([event])


def test_failed_write_leaves_no_partial_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    def broken_write(*_: object, **__: object) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(pq, "write_table", broken_write)
    with pytest.raises(SinkError, match="disk full"):
        ParquetLandingSink(tmp_path).write(events())
    assert [p for p in tmp_path.rglob("*") if p.is_file()] == []


def test_read_landing_when_empty(tmp_path: Path) -> None:
    assert read_landing(tmp_path / "missing").num_rows == 0
    (tmp_path / "empty").mkdir()
    assert read_landing(tmp_path / "empty").num_rows == 0
