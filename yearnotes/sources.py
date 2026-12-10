"""The window a year note covers, and the documents it draws on.

A plan's sources are its own documents. For a New York City fund they are
also the Comptroller's documents whose filename names that fund (see
``city_funds``).

Two dates per document, deliberately separate:

``doc_date``    when the document belongs in time, used to place it in the
                window.
``data_as_of``  what date its figures run to, used to date performance. A
                monthly performance report is prepared for a meeting two
                months after the month it reports, so the two differ, and a
                report whose month cannot be read has no ``data_as_of`` at all
                rather than borrowing the day it happened to be downloaded.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date

from database import Document, NON_MEETING_DOC_TYPES, as_utc

from . import city_funds
from .city_funds import COMPTROLLER_ID


def window(run_date: date) -> tuple[date, date]:
    """The 12 months to ``run_date``, both ends included."""
    try:
        start = run_date.replace(year=run_date.year - 1)
    except ValueError:                      # 29 February
        start = run_date.replace(year=run_date.year - 1, day=28)
    return start, run_date


def _d(value) -> date | None:
    value = as_utc(value)
    return value.date() if value else None


def is_monthly_report(doc) -> bool:
    return doc.plan_id == COMPTROLLER_ID and doc.doc_type == "performance"


def doc_date(doc) -> date | None:
    if doc.meeting_date:
        return _d(doc.meeting_date)
    if is_monthly_report(doc):
        ym = city_funds.report_month(doc.filename)
        if ym:
            return city_funds.month_end(*ym)
    return _d(doc.downloaded_at)


def data_as_of(doc) -> date | None:
    if is_monthly_report(doc):
        return city_funds.report_data_date(doc.filename)
    return doc_date(doc)


def is_board_material(doc) -> bool:
    """Something a board met over: not an annual report, not a performance report."""
    return doc.doc_type not in NON_MEETING_DOC_TYPES


@dataclass
class SourceSet:
    plan_id: str
    docs: list = field(default_factory=list)
    # In-window Comptroller documents that name no fund, or two. Reported,
    # never used.
    unplaced: list = field(default_factory=list)


def source_documents(session, plan_id: str, start: date, end: date) -> SourceSet:
    """Documents dated inside the window, newest first. Loads no text."""
    out = SourceSet(plan_id)

    def in_window(d) -> bool:
        when = doc_date(d)
        return when is not None and start <= when <= end

    out.docs = [d for d in session.query(Document).filter(Document.plan_id == plan_id)
                if in_window(d)]
    if city_funds.is_city_fund(plan_id):
        for d in session.query(Document).filter(Document.plan_id == COMPTROLLER_ID):
            if not in_window(d):
                continue
            fund = city_funds.fund_for_filename(d.filename)
            if fund == plan_id:
                out.docs.append(d)
            elif fund is None:
                out.unplaced.append(d)

    newest_first = lambda d: (doc_date(d), d.id)
    out.docs.sort(key=newest_first, reverse=True)
    out.unplaced.sort(key=newest_first, reverse=True)
    return out
