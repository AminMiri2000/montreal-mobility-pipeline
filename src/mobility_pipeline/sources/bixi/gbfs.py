"""Client for a GBFS (General Bikeshare Feed Specification) system.

GBFS publishes one auto-discovery file (``gbfs.json``) listing the URLs of the
other feeds. We read feed URLs from it on each run instead of hard-coding them,
as the spec recommends, so a moved feed does not silently break ingestion.

The client accepts the discovery layouts of GBFS 1.x/2.x (feeds grouped by
language) and 3.x (a single feed list), and both timestamp styles: POSIX
seconds (1.x/2.x) and RFC 3339 strings (3.x). BIXI currently serves the 1.x/2.x
style without a ``version`` field.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

import requests

from ...errors import SourceError
from ...events import Clock, JsonObject, JsonValue, from_epoch, utc_now
from ..http import get_json


def parse_gbfs_time(value: JsonValue) -> datetime | None:
    """Parse a GBFS timestamp: POSIX seconds (<= 2.x) or RFC 3339 (3.x).

    Returns None for missing or unusable values, so callers decide how to
    handle them instead of the parser guessing a time.
    """
    if isinstance(value, bool):  # bool is an int subclass; never a timestamp
        return None
    if isinstance(value, int | float):
        return from_epoch(value) if value > 0 else None
    if isinstance(value, str) and value:
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return None
        return parsed if parsed.tzinfo is not None else None
    return None


@dataclass(frozen=True)
class GbfsFeed:
    """One fetched GBFS feed.

    Attributes:
        name: Feed name, e.g. ``"station_status"``.
        url: Where it was fetched from.
        last_updated: When the operator last refreshed the feed (UTC).
        ttl: Seconds the operator says the data stays fresh.
        data: The feed's ``data`` object.
        fetched_at: When we received it (UTC).
    """

    name: str
    url: str
    last_updated: datetime
    ttl: int
    data: JsonObject
    fetched_at: datetime

    @property
    def age_seconds(self) -> float:
        """How stale the feed was when fetched (operator time to our time)."""
        return (self.fetched_at - self.last_updated).total_seconds()


class GbfsClient:
    """Reads feeds of one GBFS system, resolving URLs via auto-discovery."""

    def __init__(
        self,
        session: requests.Session,
        discovery_url: str,
        language: str = "en",
        timeout: float = 20.0,
        clock: Clock = utc_now,
    ) -> None:
        self._session = session
        self._discovery_url = discovery_url
        self._language = language
        self._timeout = timeout
        self._clock = clock
        self._feed_urls: dict[str, str] | None = None

    def feed_urls(self) -> dict[str, str]:
        """Feed name -> URL from the discovery file (fetched once per client)."""
        if self._feed_urls is None:
            document = self._get_object(self._discovery_url)
            self._feed_urls = _feed_urls_from_discovery(document, self._language)
        return dict(self._feed_urls)

    def fetch(self, name: str) -> GbfsFeed:
        """Fetch one feed by its GBFS name."""
        urls = self.feed_urls()
        if name not in urls:
            raise SourceError(
                f"GBFS feed {name!r} is not published; available: {', '.join(sorted(urls))}"
            )
        url = urls[name]
        document = self._get_object(url)
        fetched_at = self._clock()
        data = document.get("data")
        if not isinstance(data, dict):
            raise SourceError(f"GBFS feed {name!r} has no 'data' object")
        # A missing or broken last_updated is a contract violation, but the data
        # itself may still be fine; fall back to our receive time and let the
        # feed-age metric (0 s) look suspicious rather than dropping the poll.
        last_updated = parse_gbfs_time(document.get("last_updated")) or fetched_at
        ttl = document.get("ttl")
        return GbfsFeed(
            name=name,
            url=url,
            last_updated=last_updated,
            ttl=ttl if isinstance(ttl, int) and not isinstance(ttl, bool) else 0,
            data=data,
            fetched_at=fetched_at,
        )

    def _get_object(self, url: str) -> JsonObject:
        document = get_json(self._session, url, self._timeout)
        if not isinstance(document, dict):
            raise SourceError(f"{url} returned JSON that is not an object")
        return document


def _feed_urls_from_discovery(document: JsonObject, language: str) -> dict[str, str]:
    """Extract feed URLs from a 1.x/2.x (per-language) or 3.x discovery file."""
    data = document.get("data")
    if not isinstance(data, dict):
        raise SourceError("GBFS discovery file has no 'data' object")

    feeds: JsonValue
    if "feeds" in data:  # GBFS 3.x: one language-independent list
        feeds = data["feeds"]
    else:  # GBFS 1.x/2.x: {"en": {"feeds": [...]}, "fr": {...}}
        languages = [lang for lang, block in data.items() if isinstance(block, dict)]
        if not languages:
            raise SourceError("GBFS discovery file lists no languages")
        chosen = language if language in languages else sorted(languages)[0]
        block = data[chosen]
        feeds = block.get("feeds") if isinstance(block, dict) else None

    if not isinstance(feeds, list):
        raise SourceError("GBFS discovery file has no feed list")
    urls: dict[str, str] = {}
    for feed in feeds:
        if isinstance(feed, dict):
            name, url = feed.get("name"), feed.get("url")
            if isinstance(name, str) and isinstance(url, str):
                urls[name] = url
    if not urls:
        raise SourceError("GBFS discovery file lists no usable feeds")
    return urls
