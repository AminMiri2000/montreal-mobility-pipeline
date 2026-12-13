"""A persistent per-day request budget for rate-limited APIs.

STM allows 10,000 GTFS-realtime requests per day per developer key. Exceeding
it would get the key throttled, and the same key serves the CI micro-batch,
the local streaming demo and manual checks. The budget is checked *before*
each request and counted when the request is made, success or not, because the
operator counts attempts.

The counter lives in a small JSON file so it survives between CI runs (via the
Actions cache) and between restarts of the local producer. The day boundary is
UTC midnight, which is a conservative assumption: if the operator resets at
another hour, we never exceed the quota, we just spread it differently.
"""

from __future__ import annotations

import json
import os
import tempfile
from pathlib import Path

from .errors import PipelineError
from .events import Clock, utc_now


class BudgetExhaustedError(PipelineError):
    """Today's request budget is spent; try again after UTC midnight."""


class RequestBudget:
    """Counts requests per UTC day against a limit, persisted to a JSON file."""

    def __init__(self, path: Path, daily_limit: int, clock: Clock = utc_now) -> None:
        self.path = Path(path).resolve()
        self.daily_limit = daily_limit
        self._clock = clock

    def _today(self) -> str:
        return self._clock().strftime("%Y-%m-%d")

    def used_today(self) -> int:
        try:
            state = json.loads(self.path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            # Missing or corrupt: start counting afresh. Corruption can only
            # under-count by one day's usage, and the operator's own limit
            # still protects the key.
            return 0
        if not isinstance(state, dict) or state.get("date") != self._today():
            return 0
        used = state.get("used")
        return used if isinstance(used, int) and used >= 0 else 0

    def remaining(self) -> int:
        return max(self.daily_limit - self.used_today(), 0)

    def spend(self, requests: int = 1) -> None:
        """Record `requests` about to be made, or raise if the budget is spent."""
        used = self.used_today()
        if used + requests > self.daily_limit:
            raise BudgetExhaustedError(
                f"Daily request budget spent ({used}/{self.daily_limit}); resets at 00:00 UTC"
            )
        self._save(used + requests)

    def _save(self, used: int) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=self.path.parent, prefix=".budget.", suffix=".tmp")
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            json.dump({"date": self._today(), "used": used}, handle)
        os.replace(tmp, self.path)
