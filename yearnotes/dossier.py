"""Everything the writer of a year note may use, in one JSON-able dict.

The writer sees this and nothing else, and the number check compares the
finished note against it. So a figure that is not in here cannot reach a
note, and anything the reader will want totalled or dated has to be worked
out here rather than left to the writer.
"""
from __future__ import annotations

import json
import re
from datetime import date

from database import CafrExtract, Document, IpsDocument, Plan, Summary, as_utc

from . import checks, commitments, facts, performance, sources
from .commitments import CLASS_LABELS


def _iso(d) -> str | None:
    return d.isoformat() if d else None


# A summary's note on a figure is usually the benchmark's name. These words
# mark one that says how something did or why, which is what a reader wants.
_VIEW = re.compile(
    r"outperform|underperform|out-perform|under-perform|driven|drove|drag|detract|contribut|"
    r"lagg|led by|strong|weak|headwind|tailwind|due to|because|impact|concern|watch|"
    r"exceed|trail|ahead of|behind|beat|missed|offset|benefit|hurt|rebound|recover", re.I)
_NOT_A_VIEW = re.compile(r"not (?:yet )?(?:finali[sz]ed|available|provided|included|reported)|"
                         r"no specific|not disclosed", re.I)
_MAX_COMMENTARY = 24


_BY_FIGURE = re.compile(
    r"\s+(?:by|of)\s+(?:approximately\s+|about\s+)?[-−+]?\$?\d[\d.,]*\s?"
    r"(?:%|bps?\b|basis\s+points?|percentage\s+points?|points?|pts?)?"
    r"(?:\s+\d+\s?-?(?:yrs?|years?|months?|mos?)\b)?", re.I)
_HAS_FIGURE = re.compile(r"(?<![+\w])\d[\d.,]*\s?(?:%|bps?\b|basis)", re.I)


def view_only(note: str) -> str | None:
    """A note's view with its figures taken out, or None if nothing is left.

    The summaries' notes mix a judgement ("underperformed, driven by office
    exposure") with figures that are unchecked and sometimes the benchmark's.
    The writer ignored an instruction not to quote them, so they are removed
    before it sees the note.
    """
    kept = []
    for clause in re.split(r";", note):
        # "Index +1%" is the benchmark's name; the writer read it as a 1% margin.
        clause = re.sub(r"\s+\+\s?\d[\d.]*\s?(?:%|bps?\b|basis\s+points?)", "", clause, flags=re.I)
        clause = _BY_FIGURE.sub("", clause).strip(" ,.")
        if clause and _VIEW.search(clause) and not _HAS_FIGURE.search(clause):
            kept.append(clause)
    return "; ".join(kept) or None


_TOTAL_FUND = re.compile(r"\btotal\s+(?:fund|plan|portfolio|system)\b|^\s*(?:total|composite)\s*$", re.I)
_SAYS_UP = re.compile(r"\b(?:outperform\w*|out-perform\w*|exceed\w*|beat|ahead of)\b", re.I)
_SAYS_DOWN = re.compile(r"\b(?:underperform\w*|under-perform\w*|lagg\w*|trail\w*|behind|missed)\b", re.I)


def _contradicted(view: str, item: dict) -> bool:
    """Whether the item's own return and benchmark say the opposite of its view."""
    ret, bench = item.get("return_pct"), item.get("benchmark_pct")
    if not isinstance(ret, (int, float)) or not isinstance(bench, (int, float)):
        return False
    up, down = bool(_SAYS_UP.search(view)), bool(_SAYS_DOWN.search(view))
    if up == down:                      # says neither, or both over different periods
        return False
    return (up and ret < bench) or (down and ret > bench)


def _commentary(session, docs) -> list[dict]:
    """What the documents say about performance, newest first."""
    when = {d.id: sources.doc_date(d) for d in docs}
    out = []
    if not when:
        return out
    for doc_id, payload in (session.query(Summary.document_id, Summary.performance_data)
                            .filter(Summary.document_id.in_(list(when)))):
        try:
            items = json.loads(payload or "[]")
        except ValueError:
            continue
        for it in items if isinstance(items, list) else []:
            note = it.get("note") if isinstance(it, dict) else None
            if not isinstance(note, str) or _NOT_A_VIEW.search(note):
                continue
            view = view_only(note)
            # The total fund's standing is read off the checked rows, not a
            # summary's gloss: one had swapped return and benchmark.
            if (view is None or _TOTAL_FUND.search(str(it.get("asset_class") or ""))
                    or _contradicted(view, it)):
                continue
            out.append({"asset_class": it.get("asset_class"), "period": it.get("period"),
                        "date": _iso(when[doc_id]), "document_id": doc_id, "note": view})
    out.sort(key=lambda c: (c["date"] or "", c["document_id"]), reverse=True)
    return out[:_MAX_COMMENTARY]


def _label_checked(session, rows: list[dict]) -> tuple[list[dict], int, int]:
    """Keep an asset-class row only if its document prints the figure beside its label.

    Total-fund rows are left alone: they come from the Comptroller's monthly
    table or the horizon table and were checked by hand, and "Total Fund" is
    not what a document calls itself ("TOTAL FIRE"). Rows from the horizon
    table carry no label and cannot be checked this way.
    """
    texts: dict[int, str] = {}
    kept, dropped, blanked = [], 0, 0
    for r in rows:
        label, doc_id = r.get("source_label"), r.get("document_id")
        if r["asset_class"] == "total" or not label or not doc_id:
            kept.append(r)
            continue
        if doc_id not in texts:        # one column, one document: the largest rows we hold
            texts[doc_id] = (session.query(Document.extracted_text)
                             .filter(Document.id == doc_id).scalar()) or ""
        if not performance.printed_near_label(label, r["return_pct"], texts[doc_id]):
            dropped += 1
            continue
        # The return stands; its benchmark has to earn its place separately.
        if r.get("benchmark_pct") is not None and not performance.benchmark_printed(
                label, r["benchmark_pct"], texts[doc_id]):
            r, blanked = {**r, "benchmark_pct": None}, blanked + 1
        kept.append(r)
    return kept, dropped, blanked


def shown_text(item: dict) -> str:
    """What the writer is shown for a fact: its paraphrase, or its quote.

    Only the quote was checked against the document. Where the paraphrase
    carries a figure the quote does not, the writer is given the quote, so it
    never sees a figure the number check would then refuse.
    """
    if checks.unmatched(item["text"], {"quote": item["quote"]}):
        return item["quote"]
    return item["text"]


def performance_as_of(rows) -> str | None:
    """The newest date a performance figure is known to run to."""
    known = [r["as_of"] for r in rows if r.get("date_known")]
    return _newest(known or [r["as_of"] for r in rows])


def _newest(dates) -> str | None:
    dates = [d for d in dates if d]
    return _iso(max(dates)) if dates else None


def _ips_versions(session, plan_id: str, start: date, end: date) -> list[dict]:
    """IPS versions first fetched in the window, when they replaced an earlier one."""
    versions = (session.query(IpsDocument).filter(IpsDocument.plan_id == plan_id)
                .order_by(IpsDocument.fetched_at).all())
    if len(versions) < 2:
        return []            # a first version is not a change
    out = []
    for v in versions[1:]:
        when = as_utc(v.fetched_at).date() if v.fetched_at else None
        if when and start <= when <= end:
            out.append({"date": _iso(when), "filename": v.filename})
    return out


def _annual_report(session, plan_id: str):
    extract = (session.query(CafrExtract).filter(CafrExtract.plan_id == plan_id,
                                                 CafrExtract.fiscal_year.isnot(None))
               .order_by(CafrExtract.fiscal_year.desc()).first())
    if extract is None:
        return None, None
    returns = [{"scope": p.scope, "period": p.period, "return_pct": p.return_pct,
                "benchmark_pct": p.benchmark_return_pct}
               for p in extract.performance if p.return_pct is not None]
    return {"fiscal_year": extract.fiscal_year, "returns": returns}, extract.document_id


def build_dossier(session, plan_id: str, run_date: date) -> dict:
    plan = session.get(Plan, plan_id)
    start, end = sources.window(run_date)
    sset = sources.source_documents(session, plan_id, start, end)
    board = [d for d in sset.docs if sources.is_board_material(d)]

    perf = performance.performance_rows(session, plan_id, sset, start)
    perf, unverified, unverified_benchmarks = _label_checked(session, perf)
    invest = commitments.new_commitments(session, plan_id, start, end)
    items = facts.facts_for(session, board)
    versions = _ips_versions(session, plan_id, start, end)
    annual, annual_doc_id = _annual_report(session, plan_id)

    def section(category: str) -> dict:
        chosen = [i for i in items if i["category"] == category]
        return {"as_of": _newest(i["date"] for i in chosen),
                "items": [{"text": shown_text(i), "quote": i["quote"], "date": _iso(i["date"]),
                           "document_id": i["document_id"]} for i in chosen]}

    ips = section("ips")
    ips["new_versions"] = versions
    ips["as_of"] = max(filter(None, [ips["as_of"]] + [v["date"] for v in versions]),
                       default=None)

    used = {r["document_id"] for r in perf if r["document_id"]}
    used |= {c["document_id"] for c in _commentary(session, sset.docs)}
    used |= {i for r in invest for i in r["document_ids"]}
    used |= {i["document_id"] for i in items}
    if annual and annual["returns"] and annual_doc_id:
        used.add(annual_doc_id)
    source_docs = (session.query(Document).filter(Document.id.in_(used)).all()
                   if used else [])
    source_docs.sort(key=lambda d: (sources.doc_date(d) or date.min, d.id), reverse=True)

    doc_dates = [sources.doc_date(d) for d in sset.docs]
    return {
        "plan": {"id": plan.id, "name": plan.name, "abbreviation": plan.abbreviation},
        "window": {"start": _iso(start), "end": _iso(end),
                   "earliest_source": _iso(min(doc_dates)) if doc_dates else None},
        "performance": {
            "as_of": performance_as_of(perf),
            "rows": [{**r, "as_of": _iso(r["as_of"])} for r in perf],
            "commentary": _commentary(session, sset.docs)},
        "investments": {
            "as_of": _newest(r["date"] for r in invest),
            "rows": [{**r, "asset_class": CLASS_LABELS[r["asset_class"]],
                      "date": _iso(r["date"])} for r in invest],
            "totals": {CLASS_LABELS[k]: v for k, v in commitments.totals(invest).items()}},
        "ips": ips,
        "staffing": section("staffing"),
        "other": section("other"),
        "annual_report": annual,
        "counts": {"documents": len(sset.docs), "board_documents": len(board),
                   "unplaced": len(sset.unplaced), "unverified_rows": unverified,
                   "unverified_benchmarks": unverified_benchmarks,
                   "unread": len(facts.pending(session, board))},
        "sources": [{"document_id": d.id, "date": _iso(sources.doc_date(d)),
                     "filename": d.filename, "url": d.url} for d in source_docs],
    }
