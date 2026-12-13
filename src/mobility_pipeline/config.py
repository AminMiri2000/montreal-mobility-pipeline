"""Runtime configuration.

All settings come from environment variables (twelve-factor style), with
defaults that run the pipeline locally for free. The object is frozen and
validated on creation, so a bad value fails at start-up rather than half-way
through a poll.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from .errors import ConfigError

# BIXI's GBFS auto-discovery file. Feed URLs are read from it at run time rather
# than hard-coded, as the GBFS spec intends, so a moved feed does not break us.
DEFAULT_BIXI_GBFS_URL = "https://gbfs.velobixi.com/gbfs/gbfs.json"
DEFAULT_USER_AGENT = (
    "montreal-mobility-pipeline/0.1 "
    "(portfolio project; https://github.com/AminMiri2000/montreal-mobility-pipeline)"
)


@dataclass(frozen=True)
class Settings:
    """Typed, validated pipeline settings.

    Attributes:
        data_dir: Root folder for the landing zone and (later) the warehouse.
            A relative path is resolved against the current directory once, at
            start-up, so later code never depends on where it is called from.
        bixi_gbfs_url: BIXI's GBFS auto-discovery URL.
        bixi_language: Preferred GBFS language; falls back to any published one.
        request_timeout: Per-request timeout in seconds.
        max_retries: Retries for transient HTTP failures (5xx, timeouts).
        user_agent: Identifies this client to upstream operators, so they can
            contact us instead of blocking us if we misbehave.
    """

    data_dir: Path = Path("data")
    bixi_gbfs_url: str = DEFAULT_BIXI_GBFS_URL
    bixi_language: str = "en"
    request_timeout: float = 20.0
    max_retries: int = 3
    user_agent: str = DEFAULT_USER_AGENT

    def __post_init__(self) -> None:
        if self.request_timeout <= 0:
            raise ConfigError(f"request_timeout must be positive, got {self.request_timeout}")
        if not 0 <= self.max_retries <= 10:
            raise ConfigError(f"max_retries must be 0-10, got {self.max_retries}")
        if not self.bixi_gbfs_url.startswith(("https://", "http://")):
            raise ConfigError(f"bixi_gbfs_url must be an http(s) URL, got {self.bixi_gbfs_url!r}")
        # Frozen dataclass: object.__setattr__ is the documented way to
        # normalise a field during __post_init__.
        object.__setattr__(self, "data_dir", Path(self.data_dir).expanduser().resolve())

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        """Build settings from environment variables, falling back to defaults."""
        env = os.environ if env is None else env
        try:
            return cls(
                data_dir=Path(env.get("PIPELINE_DATA_DIR", "data")),
                bixi_gbfs_url=env.get("BIXI_GBFS_URL", DEFAULT_BIXI_GBFS_URL),
                bixi_language=env.get("BIXI_LANGUAGE", "en"),
                request_timeout=float(env.get("PIPELINE_HTTP_TIMEOUT", "20")),
                max_retries=int(env.get("PIPELINE_HTTP_RETRIES", "3")),
            )
        except ValueError as exc:  # e.g. PIPELINE_HTTP_TIMEOUT=abc
            raise ConfigError(f"Invalid numeric environment variable: {exc}") from exc

    @property
    def landing_dir(self) -> Path:
        """Root of the raw landing zone (append-only Parquet files)."""
        return self.data_dir / "landing"
