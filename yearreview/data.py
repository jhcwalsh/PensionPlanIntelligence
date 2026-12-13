"""Everything the corpus-wide year review may state, in one JSON-able dict.

The same bargain as a plan note's dossier: the writer sees this and nothing
else, and the number check compares its prose against it. Every statistic is
worked out here, with the number of plans behind it, because the writer is
told to do no arithmetic.

Three rules decide what gets in:

- Year-ends are never pooled. A June fiscal year and a calendar year are
  different twelve months, so each quarter-end is its own group.
- A group or an asset class is ``quotable`` only with ``MIN_PLANS`` plans or
  more behind it. Smaller ones are kept, marked, and left out of the prose
  and the tables.
- Returns come from ``plan_asset_class_horizon`` and commitments from
  ``fund_commitments``; both are already built nightly. Nothing here reads
  ``extracted_text`` or calls a model.
"""
from __future__ import annotations

import json
import statistics
from collections import defaultdict
from datetime import date

from database import (Document, Fund, FundCommitment, Plan, PlanAssetClassHorizon,
                      PlanNoteFactRead)
from yearnotes import city_funds, dossier as plan_dossier, facts, performance, sources
from yearnotes.city_funds import COMPTROLLER_ID
from yearnotes.commitments import CLASS_LABELS as PRIVATE_LABELS, PRIVATE_CLASSES

MIN_PLANS = 10
# A total-fund return outside this range in one year is a mislabel, not a result.
TOTAL_BOUNDS = (-25.0, 35.0)
CLASS_BOUNDS = (-60.0, 90.0)
MULTI_YEAR = ("3y", "5y", "10y")
CATEGORIES = ("ips", "staffing", "other")

CLASS_LABELS = {
    "public_equity_us": "US equity", "public_equity_non_us": "Non-US equity",
    "public_equity_global": "Global equity", "fixed_income_core": "Core fixed income",
    "fixed_income_credit": "Credit", "private_equity": "Private equity",
    "private_credit": "Private credit", "real_estate": "Real estate",
    "real_assets_infrastructure": "Real assets", "hedge_funds_absolute_return": "Hedge funds",
}
_QUARTER_END = {"1": "31 March", "2": "30 June", "3": "30 September", "4": "31 December"}


def period_label(period_end: str) -> str:
    """'2026Q2' -> 'year to 30 June 2026'."""
    return f"year to {_QUARTER_END[period_end[5]]} {period_end[:4]}"


def quarters(start: date, end: date) -> list[str]:
    """The quarter-ends that fall inside the window, oldest first."""
    out = []
    for year in range(start.year, end.year + 1):
        for q, (month, day) in enumerate(((3, 31), (6, 30), (9, 30), (12, 31)), 1):
            if start <= date(year, month, day) <= end:
                out.append(f"{year}Q{q}")
    return out


def stats(pairs: list[tuple[str, float]]) -> dict:
    """Median and quartiles of (plan, return) pairs, with the plan count.

    No lowest and highest, on purpose. The ends of each list are where the
    mislabels are (a 73% private-equity year, a quarter filed as a year), and a
    median shrugs off one of those where a "best performer" is made of it.
    """
    pairs = sorted(pairs, key=lambda p: p[1])
    values = [v for _, v in pairs]
    out = {"plans": len(values), "quotable": len(values) >= MIN_PLANS}
    if not values:
        return out
    out["median_pct"] = round(statistics.median(values), 2)
    if len(values) >= 4:
        q1, _, q3 = statistics.quantiles(values, n=4, method="inclusive")
        out["lower_quartile_pct"], out["upper_quartile_pct"] = round(q1, 2), round(q3, 2)
    return out


def _horizon_rows(session, wanted: list[str]) -> tuple[list[dict], int]:
    """Usable horizon rows for these quarter-ends, and how many were thrown out."""
    q = (session.query(PlanAssetClassHorizon)
         .filter(PlanAssetClassHorizon.period_end.in_(wanted),
                 PlanAssetClassHorizon.return_pct.isnot(None),
                 PlanAssetClassHorizon.plan_id != COMPTROLLER_ID))   # five funds in one row
    rows = [{"plan_id": r.plan_id, "asset_class": r.asset_class, "horizon": r.horizon_key,
             "period_end": r.period_end, "return_pct": r.return_pct,
             "document_id": r.document_id} for r in q]
    bad = performance._mislabelled_totals(session, rows, performance.load_class_map())
    kept = []
    for n, r in enumerate(rows):
        low, high = TOTAL_BOUNDS if r["asset_class"] == "total" else CLASS_BOUNDS
        if n not in bad and low <= r["return_pct"] <= high:
            kept.append(r)
    return kept, len(rows) - len(kept)


def returns(session, start: date, end: date, names: dict[str, str]) -> dict:
    """Total-fund and asset-class one-year returns per year-end, and longer horizons."""
    wanted = quarters(start, end)
    rows, dropped = _horizon_rows(session, wanted)
    cells: dict[tuple, list] = defaultdict(list)
    for r in rows:
        cells[(r["period_end"], r["asset_class"], r["horizon"])].append(
            (names.get(r["plan_id"], r["plan_id"]), r["return_pct"]))

    groups = []
    for pe in wanted:
        total = stats(cells.get((pe, "total", "annual"), []))
        if not total["plans"]:
            continue
        classes = []
        for key, label in CLASS_LABELS.items():
            s = stats(cells.get((pe, key, "annual"), []))
            if s["plans"]:
                classes.append({"asset_class": label, **s})
        classes.sort(key=lambda c: -c["plans"])
        longer = [{"horizon": h, **stats(cells.get((pe, "total", h), []))} for h in MULTI_YEAR]
        groups.append({"period": period_label(pe), "period_end": pe, "total_fund": total,
                       "longer_horizons": [x for x in longer if x["plans"]],
                       "asset_classes": classes})
    return {"groups": groups, "rows_dropped_as_implausible_or_mislabelled": dropped,
            "min_plans_to_quote": MIN_PLANS}


def commitments(session, start: date, end: date, names: dict[str, str]) -> dict:
    """Approved private-market and hedge-fund commitments first seen in the window."""
    rows = (session.query(FundCommitment)
            .filter(FundCommitment.status == "approved",
                    FundCommitment.asset_class.in_(PRIVATE_CLASSES),
                    # A row with no fund named is a programme total as often as
                    # not: "CalPERS Staff", $12.9bn of private credit.
                    FundCommitment.fund_name_raw.isnot(None),
                    FundCommitment.first_seen >= start.isoformat(),
                    FundCommitment.first_seen <= end.isoformat()).all())

    def tally(items) -> dict:
        amounts = [r.amount_millions for r in items if r.amount_millions]
        return {"commitments": len(items), "plans": len({r.plan_id for r in items}),
                "with_an_amount": len(amounts), "amount_millions": round(sum(amounts), 1)}

    by_class, by_quarter, by_manager, by_fund = (defaultdict(list) for _ in range(4))
    for r in rows:
        by_class[r.asset_class].append(r)
        by_quarter[f"{r.first_seen[:4]}Q{(int(r.first_seen[5:7]) + 2) // 3}"].append(r)
        if r.manager_canonical:
            by_manager[r.manager_canonical].append(r)
        if r.fund_id:
            by_fund[r.fund_id].append(r)

    fund_names = ({f.id: f.canonical_name for f in
                   session.query(Fund).filter(Fund.id.in_(list(by_fund)))} if by_fund else {})
    crowded = [{"fund": fund_names.get(fid) or items[0].fund_name_raw,
                "manager": items[0].manager_canonical, **tally(items),
                "holders": sorted({names.get(r.plan_id, r.plan_id) for r in items})}
               for fid, items in by_fund.items() if len({r.plan_id for r in items}) >= 3]
    crowded.sort(key=lambda c: (-c["plans"], -c["amount_millions"]))
    managers = [{"manager": m, **tally(items)} for m, items in by_manager.items()]
    # A quarter the window only clips is not comparable with a whole one.
    whole = {q for q in by_quarter
             if date(int(q[:4]), 3 * int(q[5]) - 2, 1) >= start and q in quarters(start, end)}
    managers.sort(key=lambda m: (-m["plans"], -m["amount_millions"]))
    return {
        "total": tally(rows),
        "by_class": sorted(({"asset_class": PRIVATE_LABELS[k], **tally(v)}
                            for k, v in by_class.items()), key=lambda c: -c["commitments"]),
        "by_quarter": [{"quarter": q, "complete": q in whole, **tally(by_quarter[q])}
                       for q in sorted(by_quarter)],
        "largest": [{"plan": names.get(r.plan_id, r.plan_id), "fund": r.fund_name_raw,
                     "asset_class": PRIVATE_LABELS[r.asset_class],
                     "amount_millions": r.amount_millions}
                    for r in sorted((r for r in rows if r.amount_millions),
                                    key=lambda r: -r.amount_millions)[:8]],
        "top_managers": managers[:10],
        "most_shared_funds": crowded[:10],
    }


def plan_documents(session, start: date, end: date) -> dict[str, list]:
    """Each plan's board documents in the window. The Comptroller's go to the fund they name."""
    out = {}
    for plan in session.query(Plan).order_by(Plan.id):
        if plan.id == COMPTROLLER_ID:
            continue
        sset = sources.source_documents(session, plan.id, start, end)
        out[plan.id] = [d for d in sset.docs if sources.is_board_material(d)]
    return out


def all_facts(session, docs_by_plan: dict[str, list], names: dict[str, str]) -> dict:
    """Every cached fact for these documents, by category, newest first."""
    by_cat: dict[str, list] = {c: [] for c in CATEGORIES}
    read_plans = set()
    for plan_id, docs in docs_by_plan.items():
        for it in facts.facts_for(session, docs):
            read_plans.add(plan_id)
            by_cat[it["category"]].append({
                "plan": names.get(plan_id, plan_id), "date": it["date"].isoformat(),
                "text": plan_dossier.shown_text(it), "quote": it["quote"],
                "document_id": it["document_id"]})
    out = {}
    n = 0
    for cat, items in by_cat.items():
        items.sort(key=lambda i: (i["date"], i["document_id"]), reverse=True)
        for it in items:
            n += 1
            it["ref"] = n
        out[cat] = {"plans_with_an_item": len({i["plan"] for i in items}),
                    "item_count": len(items), "items": items}
    out["plans_read"] = len(read_plans)
    return out


def build(session, run_date: date, docs_by_plan: dict[str, list] | None = None) -> dict:
    start, end = sources.window(run_date)
    names = {p.id: (p.abbreviation or p.name) for p in session.query(Plan)}
    if docs_by_plan is None:
        docs_by_plan = plan_documents(session, start, end)
    unread = sum(len(facts.pending(session, docs)) for docs in docs_by_plan.values())
    rets = returns(session, start, end, names)
    with_return = {g["period"]: g["total_fund"]["plans"] for g in rets["groups"]}
    return {
        "window": {"start": start.isoformat(), "end": end.isoformat()},
        "coverage": {
            "plans_tracked": len(docs_by_plan),
            "plans_with_board_documents": sum(1 for d in docs_by_plan.values() if d),
            "board_documents": sum(len(d) for d in docs_by_plan.values()),
            "documents_awaiting_a_fact_read": unread,
            "plans_with_a_total_fund_return": with_return},
        "returns": rets,
        "commitments": commitments(session, start, end, names),
        "facts": all_facts(session, docs_by_plan, names),
    }
