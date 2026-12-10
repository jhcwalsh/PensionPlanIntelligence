"""A plan's new commitments in private markets and hedge funds.

Read from ``fund_commitments``, which the fund-crowding build already keeps:
only ``approved`` rows are holdings.

A New York City fund's commitments are filed under the Comptroller. Each row
lists the documents it was found in, and a document's filename names the
fund, so a Comptroller row belongs to a fund when at least one of its
evidence documents does. A row found in two funds' documents is both funds'.

**But a row has one amount and one first-seen date, and they are whichever
fund's the build met first.** Nearly half the Comptroller's rows are shared
(32 of 70 on 2026-12-09), and the first real notes gave NYCERS and Fire the
same $256.5m to one KKR fund. So for a shared row a fund keeps the amount only
when one of its own documents states that figure, and is otherwise listed
without a size; and the row is dated by that fund's own documents.
"""
from __future__ import annotations

import json
from datetime import date

from database import Document, FundCommitment

from . import checks, city_funds, sources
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


def _evidence(row) -> list[tuple[int, str]]:
    """(document id, quote) for each piece of evidence on a row."""
    try:
        items = json.loads(row.evidence or "[]")
    except ValueError:
        return []
    if not isinstance(items, list):
        return []
    return [(i["document_id"], i.get("quote") or "") for i in items
            if isinstance(i, dict) and isinstance(i.get("document_id"), int)]


def _states(amount: float, quotes: list[str]) -> bool:
    """Whether any of these quotes gives this amount (in millions)."""
    return not checks.unmatched(f"${amount:g} million", {"quotes": quotes})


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

    evidence = {r.id: _evidence(r) for r in rows}
    wanted = {i for items in evidence.values() for i, _ in items}
    docs = ({d.id: d for d in session.query(Document).filter(Document.id.in_(wanted))}
            if wanted else {})

    out = []
    for r in rows:
        items = [(i, q) for i, q in evidence[r.id] if i in docs]
        ids = [i for i, _ in items]
        amount = r.amount_millions
        when = _parse(r.first_seen)
        if r.plan_id == COMPTROLLER_ID:
            fund_of = {i: city_funds.fund_for_filename(docs[i].filename) for i in ids}
            # Only the documents that name this fund count as its evidence.
            own = [(i, q) for i, q in items if fund_of[i] == plan_id]
            if not own:
                continue
            ids = [i for i, _ in own]
            shared = any(f != plan_id for f in fund_of.values())
            if shared and amount is not None and not _states(amount, [q for _, q in own]):
                amount = None           # another fund's figure
            when = None                 # and possibly another fund's date
        if when is None:
            dates = [d for d in (sources.doc_date(docs[i]) for i in ids) if d]
            when = min(dates) if dates else None
        if when is None or not (start <= when <= end):
            continue
        out.append({
            "manager": r.manager_canonical,
            "fund": r.fund_name_raw,
            "asset_class": r.asset_class,
            "amount_millions": amount,
            "date": when,
            "document_ids": ids,
        })
    out.sort(key=lambda r: (r["date"], r["fund"] or ""), reverse=True)
    return out


def totals(rows: list[dict]) -> dict[str, dict]:
    """Count and sum per asset class, so the writer never has to add."""
    out: dict[str, dict] = {}
    for r in rows:
        t = out.setdefault(r["asset_class"], {"count": 0, "sized": 0, "total_millions": 0.0, "unsized": 0})
        t["count"] += 1
        if r["amount_millions"] is None:
            t["unsized"] += 1
        else:
            t["total_millions"] += r["amount_millions"]
    for t in out.values():
        # No sized row means no total, not a total of zero.
        t["sized"] = t["count"] - t["unsized"]
        t["total_millions"] = round(t["total_millions"], 1) if t["sized"] else None
    return out
