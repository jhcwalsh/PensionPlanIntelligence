"""A plan's performance rows for its year note.

Two routes, and the split is the point of the module.

An ordinary plan reads ``plan_asset_class_horizon``, the checked table the
Performance tab uses.

A New York City fund cannot. That table is keyed on (plan, asset class,
horizon, quarter), and all five city funds are filed under one plan, so a
"total fund" cell there is whichever fund's report was read last. A city fund
is instead read document by document, from the summaries and section reads of
the Comptroller reports whose filename names it.
"""
from __future__ import annotations

import json
import re
from datetime import date

from database import DocumentSectionRead, PlanAssetClassHorizon, Summary
from scripts.build_performance_view import (_NOT_A_RETURN_PERIOD, _as_float,
                                            canonical, horizon_key,
                                            load_class_map)

from . import city_funds, sources

# A section read is a targeted read of the passage holding the table; the
# summary saw only the front of the document.
_RANK = {"section_read": 1, "summary": 0}


_LABEL_DATE = re.compile(r"(?<!\d)(\d{1,2})/(\d{1,2})/(\d{4}|\d{2})(?!\d)")


def label_date(period: str | None) -> date | None:
    """The date a period label says its figure runs to ("ended 6/30/26"), if any."""
    m = _LABEL_DATE.search(period or "")
    if not m:
        return None
    month, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
    try:
        return date(year + 2000 if year < 100 else year, month, day)
    except ValueError:
        return None


def _rows_from_payload(payload, class_map, as_of: date, doc_id: int, kind: str) -> list[dict]:
    try:
        items = json.loads(payload)
    except (TypeError, ValueError):
        return []
    if not isinstance(items, list):
        return []
    rows = []
    for it in items:
        if not isinstance(it, dict):
            continue
        period = it.get("period") or ""
        if _NOT_A_RETURN_PERIOD.search(period):
            continue
        horizon = horizon_key(period)
        asset_class = canonical(it.get("asset_class") or "", class_map)
        ret = _as_float(it.get("return_pct"))
        if not horizon or not asset_class or ret is None:
            continue
        bench = _as_float(it.get("benchmark_pct"))
        rows.append({
            "asset_class": asset_class,
            "horizon": horizon,
            "return_pct": ret,
            "benchmark_pct": bench,
            "gap_pct": None if bench is None else round(ret - bench, 2),
            "period_label": period[:64] or None,
            # A meeting pack reports a quarter that ended months before the
            # meeting; where the label says when, believe the label.
            "as_of": label_date(period) or as_of,
            "document_id": doc_id,
            "_kind": kind,
        })
    return rows


def _city_rows(session, source_set, class_map) -> list[dict]:
    as_of = {d.id: sources.data_as_of(d) for d in source_set.docs}
    ids = [i for i, when in as_of.items() if when is not None]
    if not ids:
        return []
    rows = []
    for doc_id, payload in (session.query(Summary.document_id, Summary.performance_data)
                            .filter(Summary.document_id.in_(ids))):
        rows += _rows_from_payload(payload, class_map, as_of[doc_id], doc_id, "summary")
    for doc_id, payload in (session.query(DocumentSectionRead.document_id,
                                          DocumentSectionRead.returns_json)
                            .filter(DocumentSectionRead.document_id.in_(ids))):
        rows += _rows_from_payload(payload, class_map, as_of[doc_id], doc_id, "section_read")
    return rows


def _table_rows(session, plan_id: str, start: date) -> list[dict]:
    q = (session.query(PlanAssetClassHorizon)
         .filter(PlanAssetClassHorizon.plan_id == plan_id,
                 PlanAssetClassHorizon.as_of_date >= start,
                 PlanAssetClassHorizon.return_pct.isnot(None)))
    return [{
        "asset_class": r.asset_class,
        "horizon": r.horizon_key,
        "return_pct": r.return_pct,
        "benchmark_pct": None,
        "gap_pct": None,
        "period_label": r.period_label,
        "as_of": r.as_of_date,
        "document_id": r.document_id,
        "_kind": "summary",
    } for r in q]


def performance_rows(session, plan_id: str, source_set, start: date,
                     class_map=None) -> list[dict]:
    """One row per (asset class, horizon): the latest reading. Total first."""
    if city_funds.is_city_fund(plan_id):
        rows = _city_rows(session, source_set, class_map or load_class_map())
    else:
        rows = _table_rows(session, plan_id, start)

    best: dict[tuple, dict] = {}
    for r in rows:
        key = (r["asset_class"], r["horizon"])
        rank = (r["as_of"], _RANK[r["_kind"]])
        if key not in best or rank > (best[key]["as_of"], _RANK[best[key]["_kind"]]):
            best[key] = r
    out = sorted(best.values(),
                 key=lambda r: (r["asset_class"] != "total", r["asset_class"], r["horizon"]))
    for r in out:
        del r["_kind"]
    return out
