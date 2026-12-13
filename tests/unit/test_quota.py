from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from mobility_pipeline.quota import BudgetExhaustedError, RequestBudget

DAY1 = datetime(2026, 12, 13, 23, 59, tzinfo=UTC)
DAY2 = datetime(2026, 12, 14, 0, 1, tzinfo=UTC)


def test_spends_and_persists(tmp_path: Path) -> None:
    path = tmp_path / "state" / "budget.json"
    budget = RequestBudget(path, daily_limit=3, clock=lambda: DAY1)
    budget.spend()
    budget.spend()
    # A new instance (e.g. the next CI run) sees the same count.
    again = RequestBudget(path, daily_limit=3, clock=lambda: DAY1)
    assert (again.used_today(), again.remaining()) == (2, 1)
    again.spend()
    with pytest.raises(BudgetExhaustedError, match="3/3"):
        again.spend()


def test_resets_at_utc_midnight(tmp_path: Path) -> None:
    path = tmp_path / "budget.json"
    RequestBudget(path, 1, clock=lambda: DAY1).spend()
    assert RequestBudget(path, 1, clock=lambda: DAY2).remaining() == 1


@pytest.mark.parametrize("content", ["not json", "[1, 2]", '{"date": "2026-12-13", "used": -5}'])
def test_corrupt_state_starts_from_zero(tmp_path: Path, content: str) -> None:
    path = tmp_path / "budget.json"
    path.write_text(content)
    assert RequestBudget(path, 5, clock=lambda: DAY1).used_today() == 0
