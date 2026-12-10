"""Everything the writer of a year note may use, in one JSON-able dict.

The writer sees this and nothing else, and the number check compares the
finished note against it. So a figure that is not in here cannot reach a
note, and anything the reader will want totalled or dated has to be worked
out here rather than left to the writer.
"""
from __future__ import annotations

from datetime import date

from database import CafrExtract, Document, IpsDocument, Plan, as_utc

from . import commitments, facts, performance, sources
from .commitments import CLASS_LABELS


def _iso(d) -> str | None:
    return d.isoformat() if d else None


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
    invest = commitments.new_commitments(session, plan_id, start, end)
    items = facts.facts_for(session, board)
    versions = _ips_versions(session, plan_id, start, end)
    annual, annual_doc_id = _annual_report(session, plan_id)

    def section(category: str) -> dict:
        chosen = [i for i in items if i["category"] == category]
        return {"as_of": _newest(i["date"] for i in chosen),
                "items": [{"text": i["text"], "quote": i["quote"], "date": _iso(i["date"]),
                           "document_id": i["document_id"]} for i in chosen]}

    ips = section("ips")
    ips["new_versions"] = versions
    ips["as_of"] = max(filter(None, [ips["as_of"]] + [v["date"] for v in versions]),
                       default=None)

    used = {r["document_id"] for r in perf if r["document_id"]}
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
            "rows": [{**r, "as_of": _iso(r["as_of"])} for r in perf]},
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
                   "unplaced": len(sset.unplaced),
                   "unread": len(facts.pending(session, board))},
        "sources": [{"document_id": d.id, "date": _iso(sources.doc_date(d)),
                     "filename": d.filename, "url": d.url} for d in source_docs],
    }
