"""Which New York City fund a Comptroller document belongs to.

The investment material for NYCERS, Police, Fire, Teachers and BERS is all
published by the Comptroller's Bureau of Asset Management and filed here under
one plan, ``nycrs_comptroller``. The fund is named only in the filename.

A filename that names no fund, or two, is **unplaced** and returns ``None``.
Callers leave an unplaced document out and count it; nothing here guesses,
because the failure that matters is one fund's note quoting another's figures.
"""
from __future__ import annotations

import calendar
import json
import re
from datetime import date
from functools import lru_cache
from pathlib import Path

COMPTROLLER_ID = "nycrs_comptroller"
TOKENS_PATH = Path(__file__).resolve().parent.parent / "data" / "comptroller_fund_tokens.json"

# The month in the name is the meeting the report was prepared for; the
# figures inside run to two months before it (the 09-2026 file reports July).
_REPORT = re.compile(r"Monthly-Performance-Review-Material_(\d{2})-(\d{4})", re.I)
_DATA_LAG_MONTHS = 2


@lru_cache(maxsize=1)
def load_tokens() -> dict[str, list[str]]:
    return json.loads(TOKENS_PATH.read_text(encoding="utf-8"))


@lru_cache(maxsize=1)
def _patterns() -> dict[str, re.Pattern]:
    # Whole words only: "TRS" must not match inside "NYSTRS", nor "FIRE"
    # inside "Firefly".
    return {
        plan_id: re.compile(
            "|".join(rf"(?<![A-Za-z0-9]){re.escape(t)}(?![A-Za-z0-9])" for t in tokens),
            re.I)
        for plan_id, tokens in load_tokens().items()
    }


def is_city_fund(plan_id: str) -> bool:
    return plan_id in load_tokens()


def fund_for_filename(filename: str | None) -> str | None:
    if not filename:
        return None
    hits = [plan_id for plan_id, pat in _patterns().items() if pat.search(filename)]
    return hits[0] if len(hits) == 1 else None


def report_month(filename: str | None) -> tuple[int, int] | None:
    """(year, month) named by a monthly performance report, else None."""
    m = _REPORT.search(filename or "")
    if not m:
        return None
    month, year = int(m.group(1)), int(m.group(2))
    return (year, month) if 1 <= month <= 12 else None


def month_end(year: int, month: int) -> date:
    return date(year, month, calendar.monthrange(year, month)[1])


def report_data_date(filename: str | None) -> date | None:
    """Last day of the month a monthly report's figures run to."""
    ym = report_month(filename)
    if ym is None:
        return None
    index = ym[0] * 12 + (ym[1] - 1) - _DATA_LAG_MONTHS
    return month_end(index // 12, index % 12 + 1)
