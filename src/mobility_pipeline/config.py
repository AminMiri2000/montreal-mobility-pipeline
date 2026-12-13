"""Runtime configuration.

All settings come from environment variables (twelve-factor style), with
defaults that run the pipeline locally for free. The object is frozen and
validated on creation, so a bad value fails at start-up rather than half-way
through a poll.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

from .errors import ConfigError

# BIXI's GBFS auto-discovery file. Feed URLs are read from it at run time rather
# than hard-coded, as the GBFS spec intends, so a moved feed does not break us.
DEFAULT_BIXI_GBFS_URL = "https://gbfs.velobixi.com/gbfs/gbfs.json"
# STM GTFS-realtime v2 endpoints (developer portal, "Spec" tab). The portal is
# the source of truth; override with STM_VEHICLE_POSITIONS_URL and
# STM_TRIP_UPDATES_URL if these move.
DEFAULT_STM_VEHICLE_POSITIONS_URL = "https://api.stm.info/pub/od/gtfs-rt/ic/v2/vehiclePositions"
DEFAULT_STM_TRIP_UPDATES_URL = "https://api.stm.info/pub/od/gtfs-rt/ic/v2/tripUpdates"
# Public static schedule (no key). Always points at the current schedule period.
DEFAULT_STM_STATIC_GTFS_URL = "https://www.stm.info/sites/default/files/gtfs/gtfs_stm.zip"
# The STM quota is 10,000 requests per day per developer; keep headroom for
# manual checks and the local streaming demo, which share the same key.
DEFAULT_STM_DAILY_BUDGET = 9000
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
        stm_api_key: STM developer key; STM polling is skipped when empty.
            Excluded from repr so it never appears in logs or tracebacks.
        stm_vehicle_positions_url, stm_trip_updates_url: GTFS-realtime endpoints.
        stm_static_gtfs_url: Static schedule zip.
        stm_daily_budget: Requests per UTC day this pipeline may spend.
    """

    data_dir: Path = Path("data")
    bixi_gbfs_url: str = DEFAULT_BIXI_GBFS_URL
    bixi_language: str = "en"
    request_timeout: float = 20.0
    max_retries: int = 3
    user_agent: str = DEFAULT_USER_AGENT
    stm_api_key: str = field(default="", repr=False)
    stm_vehicle_positions_url: str = DEFAULT_STM_VEHICLE_POSITIONS_URL
    stm_trip_updates_url: str = DEFAULT_STM_TRIP_UPDATES_URL
    stm_static_gtfs_url: str = DEFAULT_STM_STATIC_GTFS_URL
    stm_daily_budget: int = DEFAULT_STM_DAILY_BUDGET

    def __post_init__(self) -> None:
        if self.request_timeout <= 0:
            raise ConfigError(f"request_timeout must be positive, got {self.request_timeout}")
        if not 0 <= self.max_retries <= 10:
            raise ConfigError(f"max_retries must be 0-10, got {self.max_retries}")
        for name in (
            "bixi_gbfs_url",
            "stm_vehicle_positions_url",
            "stm_trip_updates_url",
            "stm_static_gtfs_url",
        ):
            value = getattr(self, name)
            if not value.startswith(("https://", "http://")):
                raise ConfigError(f"{name} must be an http(s) URL, got {value!r}")
        if not 0 < self.stm_daily_budget <= 10_000:
            raise ConfigError(f"stm_daily_budget must be 1-10000, got {self.stm_daily_budget}")
        # Frozen dataclass: object.__setattr__ is the documented way to
        # normalise a field during __post_init__.
        object.__setattr__(self, "data_dir", Path(self.data_dir).expanduser().resolve())

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Settings:
        """Build settings from environment variables, falling back to defaults."""
        env = os.environ if env is None else env

        def get(name: str, default: str) -> str:
            # CI passes unset secrets and variables as empty strings; treat
            # those as "not configured" rather than as invalid values.
            value = env.get(name, "").strip()
            return value or default

        try:
            return cls(
                data_dir=Path(get("PIPELINE_DATA_DIR", "data")),
                bixi_gbfs_url=get("BIXI_GBFS_URL", DEFAULT_BIXI_GBFS_URL),
                bixi_language=get("BIXI_LANGUAGE", "en"),
                request_timeout=float(get("PIPELINE_HTTP_TIMEOUT", "20")),
                max_retries=int(get("PIPELINE_HTTP_RETRIES", "3")),
                stm_api_key=get("STM_API_KEY", ""),
                stm_vehicle_positions_url=get(
                    "STM_VEHICLE_POSITIONS_URL", DEFAULT_STM_VEHICLE_POSITIONS_URL
                ),
                stm_trip_updates_url=get("STM_TRIP_UPDATES_URL", DEFAULT_STM_TRIP_UPDATES_URL),
                stm_static_gtfs_url=get("STM_STATIC_GTFS_URL", DEFAULT_STM_STATIC_GTFS_URL),
                stm_daily_budget=int(get("STM_DAILY_BUDGET", str(DEFAULT_STM_DAILY_BUDGET))),
            )
        except ValueError as exc:  # e.g. PIPELINE_HTTP_TIMEOUT=abc
            raise ConfigError(f"Invalid numeric environment variable: {exc}") from exc

    @property
    def landing_dir(self) -> Path:
        """Root of the raw landing zone (append-only Parquet files)."""
        return self.data_dir / "landing"

    @property
    def reference_dir(self) -> Path:
        """Versioned reference data, e.g. the STM static schedule."""
        return self.data_dir / "reference"

    @property
    def state_dir(self) -> Path:
        """Small bookkeeping files: request budget, archive progress."""
        return self.data_dir / "state"

    @property
    def stm_enabled(self) -> bool:
        return bool(self.stm_api_key)
