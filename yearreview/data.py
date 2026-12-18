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
import re
import statistics
from collections import defaultdict
from datetime import date

from sqlalchemy import or_

from database import (Document, Fund, FundCommitment, Plan, PlanAssetClassHorizon,
                      PlanNoteFactRead, Summary)
from yearnotes import city_funds, dossier as plan_dossier, facts, performance, sources
from yearnotes.city_funds import COMPTROLLER_ID
from yearnotes.commitments import CLASS_LABELS as PRIVATE_LABELS, PRIVATE_CLASSES

MIN_PLANS = 10
# A total-fund return outside this range in one year is a mislabel, not a result.
TOTAL_BOUNDS = (-25.0, 35.0)
CLASS_BOUNDS = (-60.0, 90.0)
MULTI_YEAR = ("3y", "5y", "10y")
CATEGORIES = ("ips", "staffing", "consultants", "other")
# A fact about an investment consultant is filed on its own, whatever the read called it.
CONSULTANT = re.compile(
    r"consultant|consulting|\bNEPC\b|Meketa|Callan|\bAon\b|Verus|Wilshire|\bRVK\b|Mercer|"
    r"Cambridge Associates|StepStone|Hamilton Lane|Albourne|Townsend|Segal Marco|Marquette|"
    r"Cliffwater|Aksia|Mariner|AndCo|Fiducient|Asset Consulting Group", re.I)
# What boards talked about, counted from the summaries' topic lists. A theme is
# a pattern over topic strings, so the count is of plans whose documents list
# it as a topic, not of every passing mention.
AI = re.compile(r"\bAI\b|artificial intelligence|machine learning|generative", re.I)
THEMES = {
    "Asset allocation and asset-liability studies":
        r"asset allocation|asset[- ]liability|capital markets? (?:assumptions|expectations)",
    "Private equity": r"private equity",
    "Private credit": r"private (?:credit|debt)|direct lending",
    "Real estate and real assets": r"real estate|real assets?|infrastructure",
    "Hedge funds": r"hedge funds?|absolute return",
    "Actuarial valuation and funding":
        r"actuarial|funded (?:status|ratio)|contribution rates?|assumed rate|discount rate",
    "Manager searches and terminations":
        r"manager (?:search|termination|hire|selection)|\brfps?\b|request for proposals?",
    "Fees and costs": r"\bfees?\b|cost (?:savings?|reduction)|expenses?",
    "Liquidity and cash flow": r"liquidity|cash flow",
    "Risk management": r"\brisk\b",
    "Legislation": r"legislat",
    "Litigation": r"litigation|lawsuit|class action",
    "ESG, climate and proxy voting":
        r"\besg\b|climate|proxy voting|sustainab|divest|stewardship",
    "Cybersecurity and technology": r"cyber|information (?:security|technology)|data breach",
    "Artificial intelligence": AI.pattern,
    "Tariffs and trade": r"tariff|trade (?:war|policy)",
    "Digital assets": r"crypto|bitcoin|digital assets?|blockchain",
    "Cost-of-living adjustments": r"\bcolas?\b|cost[- ]of[- ]living",
    "Emerging and diverse managers": r"emerging managers?|diverse managers?",
    "Executive recruitment and succession": r"recruitment|succession|executive search",
    "Budget": r"budget",
    "Audit": r"audit",
}
# Narrow enough that the database sends only the summaries that mention it:
# a bare "%AI%" matches "said" and "retain", which is every summary we hold.
_AI_LIKE = ["%artificial intelligence%", "%machine learning%", "%generative%"] + [
    f"%{a}AI{b}%" for a in (" ", "(", "/", "-") for b in (" ", ",", ".", ")", "-", "/", ";", ":", "'")]
AI_PER_DOCUMENT = 2
AI_CHARS = 320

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
    """Every cached fact for these documents, by category, newest first.

    A document that nothing dates but its download is left out. Most of those
    are archives fetched this year, and a hire recorded in 2010 minutes is not
    this year's news.
    """
    by_cat: dict[str, list] = {c: [] for c in CATEGORIES}
    read_plans = set()
    undated = 0
    for plan_id, docs in docs_by_plan.items():
        dated = [d for d in docs if not sources.is_undated(d)]
        undated += len(docs) - len(dated)
        for it in facts.facts_for(session, dated):
            read_plans.add(plan_id)
            text = plan_dossier.shown_text(it)
            cat = ("consultants" if CONSULTANT.search(text) and it["category"] != "staffing"
                   else it["category"])
            by_cat[cat].append({
                "plan": names.get(plan_id, plan_id), "date": it["date"].isoformat(),
                "text": text, "quote": it["quote"],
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
    out["undated_documents_left_out"] = undated
    return out


def _sentences(text: str) -> list[str]:
    return [p.strip() for p in re.split(r"(?<=[.!?])\s+|;\s+", text or "") if p.strip()]


def topics(session, docs_by_plan: dict[str, list], names: dict[str, str]) -> dict:
    """Themes counted over the summaries' topic lists, and what was said about AI."""
    where = {d.id: (plan_id, sources.doc_date(d)) for plan_id, docs in docs_by_plan.items()
             for d in docs if not sources.is_undated(d)}
    ids = list(where)
    plans_by_theme = {t: set() for t in THEMES}
    docs_by_theme = dict.fromkeys(THEMES, 0)
    patterns = {t: re.compile(p, re.I) for t, p in THEMES.items()}
    summarised = 0
    for n in range(0, len(ids), 2000):
        for doc_id, raw in (session.query(Summary.document_id, Summary.key_topics)
                            .filter(Summary.document_id.in_(ids[n:n + 2000]))):
            summarised += 1
            try:
                listed = " | ".join(t for t in json.loads(raw or "[]") if isinstance(t, str))
            except ValueError:
                continue
            for theme, pat in patterns.items():
                if pat.search(listed):
                    plans_by_theme[theme].add(where[doc_id][0])
                    docs_by_theme[theme] += 1
    themes = sorted(({"theme": t, "plans": len(plans_by_theme[t]), "documents": docs_by_theme[t]}
                     for t in THEMES if plans_by_theme[t]),
                    key=lambda x: (-x["plans"], -x["documents"]))

    # The AI passages: only the summaries that mention it are fetched.
    items, seen, ai_plans, ai_docs = [], set(), set(), 0
    for n in range(0, len(ids), 2000):
        q = (session.query(Summary.document_id, Summary.summary_text)
             .filter(Summary.document_id.in_(ids[n:n + 2000]),
                     or_(*[Summary.summary_text.like(p) for p in _AI_LIKE])))
        for doc_id, text in q:
            hits = [s for s in _sentences(text) if AI.search(s)][:AI_PER_DOCUMENT]
            if not hits:
                continue
            plan_id, when = where[doc_id]
            ai_plans.add(plan_id)
            ai_docs += 1
            for s in hits:
                s = s[:AI_CHARS]
                if (plan_id, s) not in seen:
                    seen.add((plan_id, s))
                    items.append({"plan": names.get(plan_id, plan_id),
                                  "date": when.isoformat(), "text": s,
                                  "document_id": doc_id})
    items.sort(key=lambda i: (i["date"], i["document_id"]), reverse=True)
    for n, it in enumerate(items, 1):
        it["ref"] = 100000 + n
    return {"documents_with_a_summary": summarised, "themes": themes,
            "ai": {"plans_with_a_mention": len(ai_plans), "documents_with_a_mention": ai_docs,
                   "item_count": len(items), "items": items}}


def appendix(session, docs_by_plan: dict[str, list], start: date, end: date) -> dict:
    """One row per plan: what we hold for it. For the appendix table, never the writer."""
    rows_kept, _ = _horizon_rows(session, quarters(start, end))
    year_ends = defaultdict(set)
    for r in rows_kept:
        if r["asset_class"] == "total" and r["horizon"] == "annual":
            year_ends[r["plan_id"]].add(r["period_end"])
    commits = defaultdict(int)
    for (plan_id,) in (session.query(FundCommitment.plan_id)
                       .filter(FundCommitment.status == "approved",
                               FundCommitment.asset_class.in_(PRIVATE_CLASSES),
                               FundCommitment.fund_name_raw.isnot(None),
                               FundCommitment.first_seen >= start.isoformat(),
                               FundCommitment.first_seen <= end.isoformat())):
        commits[plan_id] += 1
    read = set()
    all_ids = [d.id for docs in docs_by_plan.values() for d in docs]
    for n in range(0, len(all_ids), 2000):
        read |= {i for (i,) in session.query(PlanNoteFactRead.document_id).filter(
            PlanNoteFactRead.document_id.in_(all_ids[n:n + 2000]),
            PlanNoteFactRead.prompt_hash == facts.prompt_hash())}
    rows = []
    for plan in session.query(Plan).order_by(Plan.name):
        if plan.id not in docs_by_plan:
            continue
        docs = docs_by_plan[plan.id]
        listed = facts.reading_list(docs)
        minutes = [d for d in docs if d.doc_type == "minutes"]
        basis = ("" if not listed else
                 "Minutes" if all(d.doc_type == "minutes" for d in listed) else "All documents")
        rows.append({
            "plan": plan.abbreviation or plan.id, "name": plan.name, "state": plan.state or "",
            "aum_billions": plan.aum_billions, "board_documents": len(docs),
            "minutes": len(minutes), "read_from": basis,
            "documents_read": sum(1 for d in docs if d.id in read),
            "return_year_ends": sorted(year_ends.get(plan.id, ())),
            "commitments": commits.get(plan.id, 0)})
    rows.sort(key=lambda r: r["plan"].lower())
    return {"rows": rows, "comptroller_commitments": commits.get(COMPTROLLER_ID, 0)}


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
        "topics": topics(session, docs_by_plan, names),
        # For the appendix table only; compose keeps it from the writer.
        "appendix": appendix(session, docs_by_plan, start, end),
    }
