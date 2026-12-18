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

import re
from urllib.parse import unquote
from dataclasses import dataclass, field
from datetime import date, timedelta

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


_YEAR = re.compile(r"(?<!\d)(19[89]\d|20[0-3]\d)(?!\d)")


def _name(doc) -> str:
    return unquote(doc.filename or "").replace("+", " ")     # "Agenda%202016%2009%2026"


def filename_date(doc) -> date | None:
    """The date in the filename, if it holds one that is not after the download."""
    from extractor import parse_date_from_filename      # heavy module, wanted only here
    named = parse_date_from_filename(_name(doc))
    got = _d(doc.downloaded_at)
    if named is None or (got and named.date() > got + timedelta(days=60)):
        return None
    return named.date()


def is_undated(doc) -> bool:
    """Nothing but the day it was downloaded says when this document is from."""
    return (not doc.meeting_date and not is_monthly_report(doc)
            and filename_date(doc) is None and not _YEAR.search(_name(doc)))


def doc_date(doc) -> date | None:
    """When the document belongs in time.

    A document with no meeting date is usually one the extractor could not
    date *because it is old*: it throws out a date more than five years before
    the download. A backfilled archive (CCCERA's minutes from 2010, fetched in
    2026) would then be dated by its download and land in this year's window.
    So the filename is asked first, and the download date stands in only when
    the filename names no earlier time.
    """
    if doc.meeting_date:
        return _d(doc.meeting_date)
    if is_monthly_report(doc):
        ym = city_funds.report_month(doc.filename)
        if ym:
            return city_funds.month_end(*ym)
    got = _d(doc.downloaded_at)
    named = filename_date(doc)
    if named:
        return named
    years = [int(y) for y in _YEAR.findall(_name(doc))]
    if years and got and max(years) < got.year - 1:
        return date(max(years), 12, 31)         # no later than the newest year it names
    return got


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
