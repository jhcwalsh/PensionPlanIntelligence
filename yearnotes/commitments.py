"""A plan's new commitments in private markets and hedge funds.

Read from ``fund_commitments``, which the fund-crowding build already keeps:
only ``approved`` rows are holdings.

A New York City fund's commitments are filed under the Comptroller. Each row
lists the documents it was found in, and a document's filename names the
fund, so a Comptroller row belongs to a fund when at least one of its
evidence documents does. A row found in two funds' documents is both funds'.
"""
from __future__ import annotations

import json
from datetime import date

from database import Document, FundCommitment

from . import city_funds, sources
from .city_funds import COMPTROLLER_ID

PRIVATE_CLASSES = ("private_equity", "private_credit", "real_estate",
                   "real_assets_infrastructure", "hedge_funds_absolute_return")
CLASS_LABELS = {
    "private_equity": "Private equity",
    "private_credit": "Private credit",
    "real_estate": "Real estate",
    "real_assets_infrastructure": "Real assets",
    "hedge_funds_absolute_return": "Hedge funds",
}


def _evidence_ids(row) -> list[int]:
    try:
        items = json.loads(row.evidence or "[]")
    except ValueError:
        return []
    if not isinstance(items, list):
        return []
    return [i["document_id"] for i in items
            if isinstance(i, dict) and isinstance(i.get("document_id"), int)]


def _parse(day: str | None) -> date | None:
    try:
        return date.fromisoformat(day) if day else None
    except ValueError:
        return None


def new_commitments(session, plan_id: str, start: date, end: date) -> list[dict]:
    plan_ids = [plan_id]
    if city_funds.is_city_fund(plan_id):
        plan_ids.append(COMPTROLLER_ID)
    rows = (session.query(FundCommitment)
            .filter(FundCommitment.plan_id.in_(plan_ids),
                    FundCommitment.status == "approved",
                    FundCommitment.asset_class.in_(PRIVATE_CLASSES))
            .all())

    evidence = {r.id: _evidence_ids(r) for r in rows}
    wanted = {i for ids in evidence.values() for i in ids}
    docs = ({d.id: d for d in session.query(Document).filter(Document.id.in_(wanted))}
            if wanted else {})

    out = []
    for r in rows:
        ids = [i for i in evidence[r.id] if i in docs]
        if r.plan_id == COMPTROLLER_ID:
            # Only the documents that name this fund count as its evidence.
            ids = [i for i in ids
                   if city_funds.fund_for_filename(docs[i].filename) == plan_id]
            if not ids:
                continue
        when = _parse(r.first_seen)
        if when is None:
            dates = [d for d in (sources.doc_date(docs[i]) for i in ids) if d]
            when = min(dates) if dates else None
        if when is None or not (start <= when <= end):
            continue
        out.append({
            "manager": r.manager_canonical,
            "fund": r.fund_name_raw,
            "asset_class": r.asset_class,
            "amount_millions": r.amount_millions,
            "date": when,
            "document_ids": ids,
        })
    out.sort(key=lambda r: (r["date"], r["fund"] or ""), reverse=True)
    return out


def totals(rows: list[dict]) -> dict[str, dict]:
    """Count and sum per asset class, so the writer never has to add."""
    out: dict[str, dict] = {}
    for r in rows:
        t = out.setdefault(r["asset_class"], {"count": 0, "total_millions": 0.0, "unsized": 0})
        t["count"] += 1
        if r["amount_millions"] is None:
            t["unsized"] += 1
        else:
            t["total_millions"] += r["amount_millions"]
    for t in out.values():
        t["total_millions"] = round(t["total_millions"], 1)
    return out
