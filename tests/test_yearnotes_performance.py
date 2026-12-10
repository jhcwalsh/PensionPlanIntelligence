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
        item(5.0, asset_class="Private Equity", period="5 Year"),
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


def test_an_undated_pack_figure_never_displaces_the_monthly_report(session):
    """The Fire pack's summary filed the equity composite's 10.66% as the total
    fund's quarter. Dated by its September meeting, it beat the July report's 2.77%."""
    from tests.yearnotes_helpers import FIRE_PACK
    report = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    pack = doc(session, COMP, FIRE_PACK, doc_type="agenda", meeting=date(2026, 9, 23))
    summarise(session, report, [item(2.77, 2.5, period="3 Month"),
                                item(1.0, asset_class="Private Equity", period="3 Month")])
    summarise(session, pack, [item(10.66, period="Q2 2026"),
                              item(9.0, asset_class="Private Equity", period="Q2 2026"),
                              item(4.0, asset_class="Private Equity", period="5 Year")])
    rows = {r["horizon"]: r for r in rows_for(session, "fdny_pension") if r["asset_class"] == "total"}
    assert rows["quarter"]["return_pct"] == 2.77
    rows = {r["horizon"]: r for r in rows_for(session, "fdny_pension") if r["asset_class"] != "total"}
    assert rows["quarter"]["return_pct"] == 1.0
    assert rows["quarter"]["date_known"] is True
    assert rows["5y"]["return_pct"] == 4.0 and rows["5y"]["date_known"] is False


def test_a_dated_pack_figure_newer_than_the_report_still_wins(session):
    from tests.yearnotes_helpers import FIRE_PACK
    report = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    pack = doc(session, COMP, FIRE_PACK, doc_type="agenda", meeting=date(2026, 12, 1))
    summarise(session, report, [item(2.77, period="3 Month")])
    summarise(session, pack, [item(3.1, period="Quarter ended 9/30/26")])
    assert {r["horizon"]: r["return_pct"] for r in rows_for(session, "fdny_pension")}["quarter"] == 3.1


def test_label_dates_written_in_words():
    from yearnotes.performance import label_date
    assert label_date("10-Year ending March 31, 2026") == date(2026, 3, 31)
    assert label_date("3 Year ending March 2026") == date(2026, 3, 31)
    assert label_date("1 Month (July 2026)") == date(2026, 7, 31)
    assert label_date("Through Sep 2025 (3-Year)") == date(2025, 9, 30)
    assert label_date("Q2 2026") is None and label_date("Maybe 2026") is None


def test_a_total_fund_figure_of_unknown_date_is_not_used(session):
    """A pack filed private equity's 11.1% since-inception IRR as the Police fund's
    total. Total-fund figures come from a dated source or not at all."""
    from tests.yearnotes_helpers import POLICE_PACK
    pack = doc(session, COMP, POLICE_PACK, doc_type="agenda", meeting=date(2026, 6, 1))
    summarise(session, pack, [item(11.1, period="ITD IRR%"),
                              item(6.0, asset_class="Private Equity", period="ITD IRR%")])
    rows = rows_for(session, "nycppf")
    assert [(r["asset_class"], r["return_pct"]) for r in rows] == [("private_equity", 6.0)]


# --- "Total Private Equity" is not the total fund ----------------------------

MISMAP = {"Total Private Equity": {"canonical": "total"},
          "Private Equity": {"canonical": "private_equity"}}


def test_names_another_class():
    from yearnotes.performance import names_another_class
    for label in ("Total Private Equity", "Total Equity Composite", "Total CRE Debt Portfolio",
                  "Total Fixed Income", "Total Real Assets", "Total Hedge Funds"):
        assert names_another_class(label), label
    for label in ("Total Fund", "Total Plan", "TOTAL FIRE", "Total Fund (Market Value)",
                  "Composite", "Total Portfolio", "NYCERS Total"):
        assert not names_another_class(label), label


def test_city_fund_row_mapped_to_total_but_naming_another_class_is_dropped(session):
    report = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    summarise(session, report, [item(13.5, asset_class="Total Private Equity", period="1 Year"),
                                item(9.0, asset_class="Total Fund", period="1 Year")])
    sset = sources.source_documents(session, "fdny_pension", START, RUN)
    rows = performance_rows(session, "fdny_pension", sset, START, class_map=MISMAP)
    assert [(r["asset_class"], r["return_pct"]) for r in rows] == [("total", 9.0)]


def test_ordinary_plan_total_row_that_was_really_another_class_is_dropped(session):
    """NYSTRS's first note led with "the total fund returned 13.5%": the private
    equity programme's return, filed as the total by the shared class mapping."""
    plans(session, "nystrs")
    minutes = doc(session, "nystrs", "minutes.pdf", doc_type="minutes", meeting=date(2026, 10, 28))
    summarise(session, minutes, [item(13.5, asset_class="Total Private Equity", period="FY2026")])
    other = doc(session, "nystrs", "july.pdf", doc_type="minutes", meeting=date(2026, 7, 29))
    summarise(session, other, [item(10.2, asset_class="Total Fund", period="1 Year")])
    for ret, d, hk in ((13.5, minutes, "annual"), (10.2, other, "3y"), (7.0, None, "5y")):
        session.add(PlanAssetClassHorizon(
            plan_id="nystrs", asset_class="total", horizon_key=hk, return_pct=ret,
            as_of_date=date(2026, 7, 29), period_end="2026Q2", source="board_doc",
            period_label="x", document_id=d.id if d else None))
    session.commit()
    sset = sources.source_documents(session, "nystrs", START, RUN)
    rows = performance_rows(session, "nystrs", sset, START, class_map=MISMAP)
    assert sorted(r["return_pct"] for r in rows) == [7.0, 10.2]     # untraceable rows are kept


# --- final review, 2026-12-10 ------------------------------------------------

def test_label_date_of_a_range_is_its_end():
    from yearnotes.performance import label_date
    assert label_date("7/1/2025 - 6/30/2026") == date(2026, 6, 30)
    assert label_date("FYTD (July 1, 2025 to March 31, 2026)") == date(2026, 3, 31)


def test_genuine_total_fund_labels_are_kept():
    from yearnotes.performance import names_another_class
    for label in ("Total Plan Assets", "Total Assets", "Total Fund - Real Return",
                  "Total Fund (Net of Fees)", "Total System", "Total Portfolio Composite"):
        assert not names_another_class(label), label
    assert names_another_class("Total Real Assets") and names_another_class("Total Fixed Income")
