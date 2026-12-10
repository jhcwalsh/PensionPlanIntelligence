"""The window, and the documents a plan's year note draws on."""
from datetime import date

from tests.yearnotes_helpers import (FIRE_PACK, POLICE_PACK, POLICE_REPORT, RUN,
                                     START, doc, plans)
from yearnotes import sources

COMP = "nycrs_comptroller"


def test_window():
    assert sources.window(date(2026, 12, 9)) == (date(2025, 12, 9), date(2026, 12, 9))
    assert sources.window(date(2028, 2, 29)) == (date(2027, 2, 28), date(2028, 2, 29))


def test_city_fund_gets_its_comptroller_documents_only(session):
    doc(session, "nycppf", "own-agenda.pdf", meeting=date(2026, 5, 1))
    doc(session, COMP, POLICE_PACK, meeting=date(2026, 6, 1))
    doc(session, COMP, FIRE_PACK, meeting=date(2026, 6, 2))
    doc(session, COMP, "ACFR-2025.pdf", doc_type="cafr", meeting=date(2026, 4, 1))
    s = sources.source_documents(session, "nycppf", START, RUN)
    assert [d.filename for d in s.docs] == [POLICE_PACK, "own-agenda.pdf"]
    assert [d.filename for d in s.unplaced] == ["ACFR-2025.pdf"]


def test_ordinary_plan_ignores_the_comptroller(session):
    doc(session, "nystrs", "minutes.pdf", doc_type="minutes", meeting=date(2026, 7, 29))
    doc(session, COMP, POLICE_PACK, meeting=date(2026, 6, 1))
    doc(session, COMP, "ACFR-2025.pdf", doc_type="cafr", meeting=date(2026, 4, 1))
    s = sources.source_documents(session, "nystrs", START, RUN)
    assert [d.plan_id for d in s.docs] == ["nystrs"] and s.unplaced == []


def test_documents_outside_the_window_are_left_out(session):
    doc(session, "nystrs", "before.pdf", meeting=date(2025, 12, 8))
    doc(session, "nystrs", "first-day.pdf", meeting=date(2025, 12, 9))
    doc(session, "nystrs", "last-day.pdf", meeting=RUN)
    doc(session, "nystrs", "future.pdf", meeting=date(2026, 12, 10))
    doc(session, "nystrs", "no-date-at-all.pdf")
    s = sources.source_documents(session, "nystrs", START, RUN)
    assert [d.filename for d in s.docs] == ["last-day.pdf", "first-day.pdf"]


def test_undated_document_falls_back_to_its_download_date(session):
    d = doc(session, "nystrs", "x.pdf", downloaded=date(2026, 3, 3))
    assert sources.doc_date(d) == date(2026, 3, 3)
    assert sources.data_as_of(d) == date(2026, 3, 3)


def test_monthly_report_dates(session):
    d = doc(session, COMP, POLICE_REPORT, doc_type="performance", downloaded=date(2026, 10, 3))
    assert sources.doc_date(d) == date(2026, 9, 30)
    assert sources.data_as_of(d) == date(2026, 7, 31)


def test_undated_report_has_no_as_of(session):
    d = doc(session, COMP, "Monthly-Performance-Review-Material-POLICE.pdf",
            doc_type="performance", downloaded=date(2026, 10, 3))
    assert sources.data_as_of(d) is None
    # It is still a document of the period, by its download date.
    assert sources.doc_date(d) == date(2026, 10, 3)


def test_board_material_excludes_annual_reports_and_monthly_reports(session):
    plans(session)
    minutes = doc(session, "nystrs", "m.pdf", doc_type="minutes", meeting=date(2026, 7, 29))
    pack = doc(session, COMP, POLICE_PACK, doc_type="agenda", meeting=date(2026, 6, 1))
    cafr = doc(session, "nystrs", "acfr.pdf", doc_type="cafr", meeting=date(2026, 10, 12))
    report = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    assert [sources.is_board_material(d) for d in (minutes, pack, cafr, report)] == [
        True, True, False, False]
