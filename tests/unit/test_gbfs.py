from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest
import responses

from mobility_pipeline.errors import SourceError
from mobility_pipeline.sources.bixi import GbfsClient
from mobility_pipeline.sources.bixi.gbfs import parse_gbfs_time
from mobility_pipeline.sources.http import build_session
from tests.conftest import GBFS_URL, NOW, STATUS_URL, fixed_clock, register_bixi


def client(language: str = "en") -> GbfsClient:
    return GbfsClient(
        build_session("t", 0), GBFS_URL, language=language, timeout=5, clock=fixed_clock
    )


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (1797138334, datetime(2026, 12, 13, 5, 5, 34, tzinfo=UTC)),
        (1797138334.5, datetime(2026, 12, 13, 5, 5, 34, 500000, tzinfo=UTC)),
        ("2026-12-13T05:05:34Z", datetime(2026, 12, 13, 5, 5, 34, tzinfo=UTC)),
        ("2026-12-13T00:05:34-05:00", datetime(2026, 12, 13, 5, 5, 34, tzinfo=UTC)),
        ("2026-12-13T05:05:34", None),  # naive: refuse to guess the zone
        ("not a time", None),
        (0, None),
        (True, None),
        (None, None),
        ("", None),
    ],
)
def test_parse_gbfs_time(value: Any, expected: datetime | None) -> None:
    assert parse_gbfs_time(value) == expected


def test_discovery_uses_preferred_language(rsps: responses.RequestsMock) -> None:
    register_bixi(rsps)
    urls = client("en").feed_urls()
    assert urls["station_status"] == STATUS_URL
    assert "system_information" in urls


def test_discovery_falls_back_to_a_published_language(rsps: responses.RequestsMock) -> None:
    register_bixi(rsps)
    # "de" is not published; the first language alphabetically ("en") is used.
    assert client("de").feed_urls()["station_status"] == STATUS_URL


def test_discovery_is_fetched_once_per_client(rsps: responses.RequestsMock) -> None:
    register_bixi(rsps)
    gbfs = client()
    gbfs.fetch("station_status")
    gbfs.fetch("station_information")
    discovery_calls = [call for call in rsps.calls if call.request.url == GBFS_URL]
    assert len(discovery_calls) == 1


def test_discovery_gbfs3_layout(rsps: responses.RequestsMock) -> None:
    rsps.get(
        GBFS_URL,
        json={"data": {"feeds": [{"name": "station_status", "url": "https://v3.test/ss"}, "junk"]}},
    )
    assert client().feed_urls() == {"station_status": "https://v3.test/ss"}


@pytest.mark.parametrize(
    "document",
    [
        {"no": "data"},
        {"data": {}},
        {"data": {"en": {"feeds": "nope"}}},
        {"data": {"en": {"feeds": [{"name": 1, "url": None}]}}},
        ["not", "an", "object"],
    ],
)
def test_bad_discovery_documents(rsps: responses.RequestsMock, document: Any) -> None:
    rsps.get(GBFS_URL, json=document)
    with pytest.raises(SourceError):
        client().feed_urls()


def test_fetch_returns_feed_with_freshness(rsps: responses.RequestsMock) -> None:
    register_bixi(rsps)
    feed = client().fetch("station_status")
    assert feed.name == "station_status"
    assert feed.ttl == 10
    assert feed.last_updated == datetime(2026, 12, 13, 5, 5, 34, tzinfo=UTC)
    assert feed.fetched_at == NOW
    assert feed.age_seconds == 6
    assert isinstance(feed.data["stations"], list)


def test_fetch_unknown_feed(rsps: responses.RequestsMock) -> None:
    register_bixi(rsps)
    with pytest.raises(SourceError, match="not published"):
        client().fetch("vehicle_status")


def test_fetch_without_data_object(rsps: responses.RequestsMock) -> None:
    rsps.get(GBFS_URL, json={"data": {"en": {"feeds": [{"name": "x", "url": STATUS_URL}]}}})
    rsps.get(STATUS_URL, json={"last_updated": 1})
    with pytest.raises(SourceError, match="no 'data'"):
        client().fetch("x")


def test_missing_last_updated_and_ttl_fall_back(rsps: responses.RequestsMock) -> None:
    rsps.get(GBFS_URL, json={"data": {"en": {"feeds": [{"name": "x", "url": STATUS_URL}]}}})
    rsps.get(STATUS_URL, json={"ttl": "ten", "data": {"stations": []}})
    feed = client().fetch("x")
    assert feed.last_updated == NOW
    assert feed.ttl == 0


def test_http_failure_is_a_source_error(rsps: responses.RequestsMock) -> None:
    register_bixi(rsps)
    rsps.replace(responses.GET, STATUS_URL, status=503)
    with pytest.raises(SourceError, match="503"):
        client().fetch("station_status")
