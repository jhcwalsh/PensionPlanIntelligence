"""A plan's performance rows for its year note."""
import json
from datetime import date

from database import DocumentSectionRead, PlanAssetClassHorizon, Summary
from tests.yearnotes_helpers import FIRE_REPORT, POLICE_REPORT, RUN, START, doc, plans
from yearnotes import sources
from yearnotes.performance import performance_rows

COMP = "nycrs_comptroller"
JULY = "1 Month (July 2026)"


def summarise(session, document, items):
    session.add(Summary(document_id=document.id, performance_data=json.dumps(items)))
    session.commit()


def section_read(session, document, items, offset=0):
    session.add(DocumentSectionRead(document_id=document.id, offset=offset,
                                    returns_json=json.dumps(items)))
    session.commit()


def item(ret, bench=None, asset_class="Total Fund", period=JULY):
    return {"period": period, "asset_class": asset_class,
            "return_pct": ret, "benchmark_pct": bench}


def rows_for(session, plan_id):
    sset = sources.source_documents(session, plan_id, START, RUN)
    return performance_rows(session, plan_id, sset, START)


def test_city_fund_reads_its_own_reports_not_the_shared_table(session):
    police = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    fire = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    summarise(session, police, [item(0.18, 0.53)])
    summarise(session, fire, [item(0.15, 0.42)])
    session.add(PlanAssetClassHorizon(
        plan_id=COMP, asset_class="total", horizon_key="month", return_pct=9.99,
        as_of_date=date(2026, 7, 31), period_end="2026Q3", source="board_doc"))
    session.commit()

    total = [r for r in rows_for(session, "nycppf") if r["asset_class"] == "total"]
    assert [r["return_pct"] for r in total] == [0.18]
    assert total[0]["benchmark_pct"] == 0.53 and total[0]["gap_pct"] == -0.35
    assert total[0]["as_of"] == date(2026, 7, 31)
    assert total[0]["document_id"] == police.id


def test_unplaced_report_supplies_no_figures(session):
    plans(session, "nycppf")
    stray = doc(session, COMP, "Monthly-Performance-Review-Material_09-2026-COMBINED.pdf",
                doc_type="performance")
    summarise(session, stray, [item(7.77)])
    assert rows_for(session, "nycppf") == []


def test_latest_reading_wins_per_cell(session):
    older = doc(session, COMP, "Monthly-Performance-Review-Material_07-2026-POLICE.pdf",
                doc_type="performance")
    newer = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    summarise(session, older, [item(2.54, period="1 Month (May 2026)")])
    summarise(session, newer, [item(0.18)])
    total = [r for r in rows_for(session, "nycppf") if r["asset_class"] == "total"]
    assert [(r["return_pct"], r["as_of"]) for r in total] == [(0.18, date(2026, 7, 31))]


def test_section_read_beats_summary_on_a_tie(session):
    report = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    summarise(session, report, [item(0.10)])
    section_read(session, report, [item(0.18)])
    assert [r["return_pct"] for r in rows_for(session, "nycppf")] == [0.18]


def test_ordinary_plan_uses_the_horizon_table(session):
    plans(session, "nystrs")
    for ac, hk, ret, as_of, pe in (
            ("private_equity", "annual", 8.1, date(2026, 7, 29), "2026Q2"),
            ("total", "annual", 10.2, date(2026, 7, 29), "2026Q2"),
            ("total", "annual", 5.5, date(2026, 1, 28), "2025Q4"),
            ("real_estate", "annual", 1.0, date(2025, 6, 30), "2025Q2")):
        session.add(PlanAssetClassHorizon(
            plan_id="nystrs", asset_class=ac, horizon_key=hk, return_pct=ret,
            as_of_date=as_of, period_end=pe, source="board_doc", period_label="1 Year"))
    session.commit()
    rows = rows_for(session, "nystrs")
    assert [(r["asset_class"], r["return_pct"]) for r in rows] == [
        ("total", 10.2), ("private_equity", 8.1)]
    assert rows[0]["benchmark_pct"] is None and rows[0]["gap_pct"] is None


def test_report_without_a_data_date_contributes_nothing(session):
    report = doc(session, COMP, "Monthly-Performance-Review-Material-POLICE.pdf",
                 doc_type="performance", downloaded=date(2026, 10, 3))
    summarise(session, report, [item(0.18)])
    assert rows_for(session, "nycppf") == []


def test_unreadable_labels_and_payloads_are_dropped(session):
    report = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    session.add(Summary(document_id=report.id, performance_data="not json"))
    session.commit()
    section_read(session, report, [item(1.0, period=""), item(None), "junk",
                                   item(2.0, asset_class="Some Unmapped Sleeve XYZ")])
    assert rows_for(session, "nycppf") == []


def test_total_sorts_first(session):
    report = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    summarise(session, report, [item(1.1, asset_class="Private Equity"), item(0.18)])
    assert [r["asset_class"] for r in rows_for(session, "nycppf")] == ["total", "private_equity"]


# --- found on the first real run, 2026-12-09 ---------------------------------

def test_a_pack_figure_is_dated_by_its_label_not_the_meeting(session):
    """A 23 September meeting pack reports the quarter to 30 June. Dated by the
    meeting, it outranked the July monthly report and put the wrong date on the section."""
    from tests.yearnotes_helpers import FIRE_PACK
    pack = doc(session, COMP, FIRE_PACK, doc_type="agenda", meeting=date(2026, 9, 23))
    summarise(session, pack, [
        item(7.4, 7.4, period="Q2 2026 (3 months ended 6/30/26)"),
        item(11.35, 13.42, period="Trailing 3 Years ended 6/30/2026"),
        item(5.0, period="5 Year"),
    ])
    rows = {r["horizon"]: r["as_of"] for r in rows_for(session, "fdny_pension")}
    assert rows["quarter"] == date(2026, 6, 30) and rows["3y"] == date(2026, 6, 30)
    assert rows["5y"] == date(2026, 9, 23)          # no date in the label: the meeting date


def test_label_dates():
    from yearnotes.performance import label_date
    assert label_date("10 Year (as of 7/31/26)") == date(2026, 7, 31)
    assert label_date("FYE 6/30/2026") == date(2026, 6, 30)
    assert label_date("1 Year") is None and label_date(None) is None
    assert label_date("ended 13/45/26") is None
