from __future__ import annotations

import pytest
import requests
import responses

from mobility_pipeline.errors import SourceError
from mobility_pipeline.sources.http import build_session, get, get_json

URL = "https://feed.test/data.json"


def test_session_identifies_itself_and_retries_transient_errors() -> None:
    session = build_session("agent/1.0", max_retries=2)
    assert session.headers["User-Agent"] == "agent/1.0"
    retry = session.get_adapter("https://x.test").max_retries  # type: ignore[attr-defined]
    assert retry.total == 2
    assert 429 in retry.status_forcelist and 404 not in retry.status_forcelist


def test_get_json(rsps: responses.RequestsMock) -> None:
    rsps.get(URL, json={"ok": True})
    assert get_json(build_session("a", 0), URL, timeout=1) == {"ok": True}


def test_non_2xx_raises_source_error(rsps: responses.RequestsMock) -> None:
    rsps.get(URL, status=403, body="forbidden")
    with pytest.raises(SourceError, match="HTTP 403"):
        get(build_session("a", 0), URL, timeout=1)


def test_network_error_raises_source_error(rsps: responses.RequestsMock) -> None:
    rsps.get(URL, body=requests.ConnectionError("down"))
    with pytest.raises(SourceError, match="failed"):
        get(build_session("a", 0), URL, timeout=1)


def test_invalid_json_raises_source_error(rsps: responses.RequestsMock) -> None:
    rsps.get(URL, body="<html>")
    with pytest.raises(SourceError, match="valid JSON"):
        get_json(build_session("a", 0), URL, timeout=1)
