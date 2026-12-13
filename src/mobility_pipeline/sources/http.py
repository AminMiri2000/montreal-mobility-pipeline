"""Shared HTTP plumbing for every source.

Centralising sessions here gives every client the same politeness and
resilience: an identifying User-Agent, timeouts on every request, and
bounded retries with exponential back-off that honour ``Retry-After``.
"""

from __future__ import annotations

from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from ..errors import SourceError

# Retry only failures that are plausibly transient. A 4xx other than 429 means
# our request is wrong (bad key, moved URL), and retrying would just hammer
# the operator.
RETRY_STATUSES = (429, 500, 502, 503, 504)


def build_session(
    user_agent: str, max_retries: int, backoff_factor: float = 1.0
) -> requests.Session:
    """Create a session with retries and an identifying User-Agent."""
    retry = Retry(
        total=max_retries,
        connect=max_retries,
        read=max_retries,
        status=max_retries,
        backoff_factor=backoff_factor,
        status_forcelist=RETRY_STATUSES,
        allowed_methods=("GET",),
        respect_retry_after_header=True,
        raise_on_status=False,  # we raise our own SourceError with context
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": user_agent})
    return session


def get_json(session: requests.Session, url: str, timeout: float) -> Any:
    """GET `url` and decode JSON, turning every failure into a `SourceError`."""
    response = get(session, url, timeout)
    try:
        return response.json()
    except ValueError as exc:
        raise SourceError(f"{url} did not return valid JSON: {exc}") from exc


def get(
    session: requests.Session,
    url: str,
    timeout: float,
    headers: dict[str, str] | None = None,
) -> requests.Response:
    """GET `url`, raising `SourceError` on network errors or non-2xx status."""
    try:
        response = session.get(url, timeout=timeout, headers=headers)
    except requests.RequestException as exc:
        raise SourceError(f"Request to {url} failed: {exc}") from exc
    if not response.ok:
        raise SourceError(f"{url} returned HTTP {response.status_code}: {response.text[:200]}")
    return response
