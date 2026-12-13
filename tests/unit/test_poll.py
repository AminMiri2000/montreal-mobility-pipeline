from __future__ import annotations

from pathlib import Path

import pytest
import responses

from mobility_pipeline.errors import PipelineError, SinkError
from mobility_pipeline.ingest import BIXI_FEEDS, new_poll_id, poll_bixi
from mobility_pipeline.sinks import ParquetLandingSink, read_landing
from mobility_pipeline.sources.bixi import GbfsClient
from tests.conftest import INFO_URL, NOW, fixed_clock, register_bixi


def test_new_poll_id_is_sortable_and_unique() -> None:
    first, second = new_poll_id(NOW), new_poll_id(NOW)
    assert first.startswith("20261213T050540Z-")
    assert first != second


def test_poll_writes_both_feeds(
    rsps: responses.RequestsMock, bixi_client: GbfsClient, tmp_path: Path
) -> None:
    register_bixi(rsps)
    report = poll_bixi(bixi_client, ParquetLandingSink(tmp_path), clock=fixed_clock)
    assert report.failed_feeds == []
    assert [f.feed for f in report.feeds] == list(BIXI_FEEDS)
    assert report.total_events == 5  # 2 information + 3 status
    assert sum(f.rejected for f in report.feeds) == 3
    assert len(report.locations) == 2
    assert read_landing(tmp_path).num_rows == 5


def test_one_failed_feed_does_not_lose_the_other(
    rsps: responses.RequestsMock, bixi_client: GbfsClient, tmp_path: Path
) -> None:
    register_bixi(rsps)
    rsps.replace(responses.GET, INFO_URL, status=500)
    report = poll_bixi(bixi_client, ParquetLandingSink(tmp_path), clock=fixed_clock)
    (failed,) = report.failed_feeds
    assert failed.feed == "station_information" and "500" in (failed.error or "")
    assert read_landing(tmp_path).num_rows == 3


def test_given_poll_id_makes_reruns_idempotent(
    rsps: responses.RequestsMock, bixi_client: GbfsClient, tmp_path: Path
) -> None:
    register_bixi(rsps)
    sink = ParquetLandingSink(tmp_path)
    for _ in range(2):
        report = poll_bixi(bixi_client, sink, feeds=["station_status"], poll_id="gh-123-1")
    assert report.poll_id == "gh-123-1"
    assert read_landing(tmp_path).num_rows == 3


@pytest.mark.parametrize(
    ("kwargs", "message"),
    [({"feeds": ["bogus"]}, "Unknown BIXI feed"), ({"poll_id": "bad id/x"}, "poll_id")],
)
def test_invalid_arguments(
    bixi_client: GbfsClient, tmp_path: Path, kwargs: dict[str, object], message: str
) -> None:
    with pytest.raises(PipelineError, match=message):
        poll_bixi(bixi_client, ParquetLandingSink(tmp_path), **kwargs)  # type: ignore[arg-type]


def test_sink_failure_aborts_the_poll(
    rsps: responses.RequestsMock, bixi_client: GbfsClient
) -> None:
    register_bixi(rsps)

    class BrokenSink:
        def write(self, events: object) -> object:
            raise SinkError("disk full")

    with pytest.raises(SinkError):
        poll_bixi(bixi_client, BrokenSink())  # type: ignore[arg-type]
