"""The shared class map must not file a programme total as the whole fund.

"Total Private Equity" mapped to ``total`` put a plan's private equity return
in the Performance tab's "Total plan" column, and left its private equity
column empty. The year notes guard against it themselves
(``names_another_class``); this test keeps the map itself honest, since the
Performance tab, the performance view and the plan twins all read it directly.
"""
import json
import re
from pathlib import Path

from yearnotes.performance import names_another_class

MAPPINGS = Path(__file__).resolve().parent.parent / "data" / "asset_class_mappings.json"

# A label that announces itself as a total: "Total X" or "X (Total)".
_TOTAL_LABEL = re.compile(r"^\s*total\b|\((?:interim\s+)?total\)\s*$", re.I)


def _mapping() -> dict:
    return json.loads(MAPPINGS.read_text(encoding="utf-8"))


def test_no_programme_total_maps_to_the_fund():
    wrong = sorted(
        label for label, entry in _mapping().items()
        if entry.get("canonical") == "total"
        and _TOTAL_LABEL.search(label)
        and names_another_class(label)
    )
    assert wrong == [], f"programme totals filed as the whole fund: {wrong}"


def test_programme_totals_map_to_their_class():
    m = _mapping()
    assert m["Total Private Equity"]["canonical"] == "private_equity"
    assert m["Total Real Estate"]["canonical"] == "real_estate"
    assert m["Total Fixed Income"]["canonical"] == "fixed_income_core"
    assert m["Total U.S. Equity"]["canonical"] == "public_equity_us"


def test_whole_fund_labels_stay_total():
    m = _mapping()
    for label in ("Total Fund", "Total Plan", "Total Portfolio", "TOTAL"):
        assert m[label]["canonical"] == "total", label
