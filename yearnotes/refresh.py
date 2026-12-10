"""Bring a plan's inputs up to date before its year note is built.

Nothing here fetches or extracts by itself: every step goes through an
existing entry point (``pipeline.run_pipeline``, ``refresh_cafrs.py``,
``summarizer.run_summarizer``, ``scripts.read_sections``,
``extract_cafr_investments.py`` and the two derived-data builds).

Two halves, split by whether they cost anything:

``fetch_and_extract``  free. Downloads new documents and annual reports and
                       extracts their text. OCR is off, because OCR is a paid
                       Haiku call; a scanned document is recorded as deferred.
``run_paid``           summarises what is new, reads the performance tables
                       of new Comptroller reports, extracts new annual
                       reports, and rebuilds the derived tables.

**The paid half is gated on its estimate, not on running spend.** The
summariser submits one Message Batch and cannot be stopped at a ceiling part
way, so ``run_paid`` refuses to start when the estimate is over the budget.
The estimate is rough: a flat figure per document.

Section reads go through OpenRouter, not Anthropic, and need
``OPENROUTER_API_KEY``; without it that step is reported as skipped.
"""
from __future__ import annotations

import json
import subprocess
import sys
from decimal import Decimal

from database import CafrExtract, Document, DocumentSectionRead, DocumentSkip, Summary
from scripts import waf_blocked_ids

from . import city_funds
from .city_funds import COMPTROLLER_ID

NO_MATERIALS = "no_materials"
SUMMARY_ESTIMATE = Decimal("0.03")     # a batched summary, averaged over Nov 2026
CAFR_ESTIMATE = Decimal("0.05")        # one Sonnet annual-report extraction
SHAPE_CHANGED = "shape changed"


class BudgetExceeded(Exception):
    pass


def _nothing_to_fetch() -> set[str]:
    with open(waf_blocked_ids.MATERIALS_FILE, encoding="utf-8") as f:
        return {p["id"] for p in json.load(f)["plans"] if p.get("blocked_by") == NO_MATERIALS}


def refresh_ids(plan_ids: list[str]) -> list[str]:
    """The plans to fetch: those asked for that publish something, plus the
    Comptroller when any New York City fund is among them."""
    skip = _nothing_to_fetch()
    out = [p for p in dict.fromkeys(plan_ids) if p not in skip]
    if any(city_funds.is_city_fund(p) for p in plan_ids) and COMPTROLLER_ID not in out:
        out.append(COMPTROLLER_ID)
    return out


def _python(*args: str):
    return subprocess.run([sys.executable, *args], check=True, text=True,
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT)


def fetch_and_extract(ids: list[str], plan_ids: list[str]) -> None:
    """The free half. ``ids`` are fetched; ``plan_ids`` get an annual-report check."""
    import pipeline
    pipeline.run_pipeline(plan_ids=ids, do_summarize=False, allow_ocr=False)
    _python("refresh_cafrs.py", *plan_ids)


def waiting(session, ids: list[str], plan_ids: list[str]) -> dict:
    """What the paid half would work on, and roughly what it would cost."""
    summarised = session.query(Summary.document_id)
    skipped = session.query(DocumentSkip.document_id)
    unsummarised = [i for (i,) in session.query(Document.id)
                    .filter(Document.plan_id.in_(ids),
                            Document.extraction_status == "done",
                            ~Document.id.in_(summarised), ~Document.id.in_(skipped))
                    .order_by(Document.id)]

    unread_reports = []
    if COMPTROLLER_ID in ids:
        read = session.query(DocumentSectionRead.document_id)
        unread_reports = [i for (i,) in session.query(Document.id)
                          .filter(Document.plan_id == COMPTROLLER_ID,
                                  Document.doc_type == "performance",
                                  Document.extraction_status == "done",
                                  ~Document.id.in_(read))
                          .order_by(Document.id)]

    extracted = session.query(CafrExtract.document_id).filter(
        CafrExtract.document_id.isnot(None))
    cafrs = sorted({p for (p,) in session.query(Document.plan_id)
                    .filter(Document.plan_id.in_(plan_ids), Document.doc_type == "cafr",
                            ~Document.id.in_(extracted))})

    estimate = len(unsummarised) * SUMMARY_ESTIMATE + len(cafrs) * CAFR_ESTIMATE
    if unread_reports:
        from scripts import read_sections
        estimate += read_sections._estimate_cost(len(unread_reports))
    return {"unsummarised": unsummarised, "unread_reports": unread_reports,
            "cafrs": cafrs, "estimate": estimate}


def run_paid(session, ids: list[str], plan_ids: list[str], budget: Decimal) -> dict:
    """The paid half. Raises BudgetExceeded before starting if the estimate is over."""
    work = waiting(session, ids, plan_ids)
    if work["estimate"] > budget:
        raise BudgetExceeded(
            f"refresh is estimated at ${work['estimate']:.2f}, over the ${budget:.2f} budget")

    import costs
    import summarizer
    output: list[str] = []
    if work["unsummarised"]:
        with costs.track("summarize", run_id="plan_notes"):
            summarizer.run_summarizer(doc_ids=work["unsummarised"])
    if work["unread_reports"]:
        output.append(_python("-m", "scripts.read_sections", "--approve",
                              "--budget", f"{budget:.2f}", "--plan", COMPTROLLER_ID,
                              "--per-plan", "0").stdout or "")
    if work["cafrs"]:
        output.append(_python("extract_cafr_investments.py", *work["cafrs"]).stdout or "")
    output.append(_python("-m", "scripts.build_performance_view").stdout or "")
    output.append(_python("-m", "scripts.build_fund_commitments").stdout or "")
    return {"estimate": work["estimate"],
            "shape_changed": any(SHAPE_CHANGED in o for o in output)}
