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


# --- found tracing the notes to their sources, 2026-12-10 --------------------

SEGMENTS = {"Emerging Markets": {"canonical": "public_equity_non_us"},
            "World ex-USA": {"canonical": "public_equity_non_us"},
            "Total Fund": {"canonical": "total"}}


def test_a_row_keeps_the_name_its_document_gave_it(session):
    """NYCERS's note said "non-US equity gained 36.86%". That was its emerging
    markets composite, filed under the broader class by the shared mapping."""
    report = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    summarise(session, report, [item(36.86, asset_class="Emerging Markets", period="1 Year")])
    sset = sources.source_documents(session, "fdny_pension", START, RUN)
    rows = performance_rows(session, "fdny_pension", sset, START, class_map=SEGMENTS)
    assert rows[0]["asset_class"] == "public_equity_non_us" and rows[0]["source_label"] == "Emerging Markets"


def test_the_broad_composite_beats_a_segment_in_the_same_report(session):
    report = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    summarise(session, report, [item(18.43, asset_class="World ex-USA", period="1 Year"),
                                item(36.86, asset_class="Emerging Markets", period="1 Year")])
    sset = sources.source_documents(session, "fdny_pension", START, RUN)
    rows = performance_rows(session, "fdny_pension", sset, START, class_map=SEGMENTS)
    assert [(r["source_label"], r["return_pct"]) for r in rows] == [("World ex-USA", 18.43)]


def test_segment_labels():
    from yearnotes.performance import is_segment
    for label in ("Emerging Markets", "POLICE-EMERGING MARKETS PASSIVE - GROSS", "US Small Cap",
                  "Domestic Passive", "Russell 1000 Growth", "International Active", "Developed Growth"):
        assert is_segment(label), label
    for label in ("Domestic Equity", "World ex-USA", "Private Equity", "FIRE-TOTAL DOMESTIC EQUITY",
                  "Hedge Funds", "Infrastructure", "Total Fund"):
        assert not is_segment(label), label


def test_printed_near_label():
    from yearnotes.performance import printed_near_label
    table = ("ASSET CLASS SUMMARY FIRE-TOTAL DOMESTIC EQUITY 7,052.27 28.37 (0.06) 4.85 20.78 18.17 "
             "FIRE-TOTAL WORLD ex-USA 2,214.80 8.91 3.10 6.12 22.19 13.73 "
             "FIRE-TOTAL PRIVATE REAL ESTATE 1,521.42 6.12 0.63 (1.20) 4.17")
    assert printed_near_label("Domestic Equity", 20.78, table)
    assert printed_near_label("Private Real Estate", -1.2, table)        # printed as (1.20)
    assert printed_near_label("World ex-USA", 22.2, table)               # the summary rounded it
    assert not printed_near_label("Emerging Markets", 22.19, table)      # the number, another label
    assert not printed_near_label("Domestic Equity", 99.9, table)        # the label, no such number
    assert not printed_near_label("Domestic Equity", 4.17, "DOMESTIC EQUITY " + "x " * 400 + "4.17")


def test_an_index_or_a_date_column_is_not_a_return(session):
    """NYCERS's US equity was the S&P 500's own return, and one "since inception"
    figure was read from a column of inception dates."""
    report = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    summarise(session, report, [
        item(22.32, asset_class="S&P 500", period="1 Year"),
        item(7.22, asset_class="Opportunistic Fixed Income", period="Inception Date"),
        item(20.78, asset_class="Domestic Equity", period="1 Year")])
    sset = sources.source_documents(session, "fdny_pension", START, RUN)
    mapping = {k: {"canonical": "public_equity_us"} for k in ("S&P 500", "Domestic Equity")}
    mapping["Opportunistic Fixed Income"] = {"canonical": "fixed_income_credit"}
    rows = performance_rows(session, "fdny_pension", sset, START, class_map=mapping)
    assert [(r["source_label"], r["return_pct"]) for r in rows] == [("Domestic Equity", 20.78)]


def test_a_number_on_the_benchmarks_line_or_the_next_row_is_not_the_funds():
    """Police "credit 8.8%" was its benchmark blend's return, printed on the line below."""
    from yearnotes.performance import printed_near_label
    table = ("POLICE-TOTAL OPPORTUNISTIC FIXED $3,412 5.49 0.89 0.73 7.30 7.37 10/01/2007 "
             "Opportunistic Fixed Income JPMGHY / CSFB 50/50 Blend Plus 200 0.74 2.38 8.80 7.21 10/01/2007")
    assert not printed_near_label("Opportunistic Fixed Income", 8.8, table)
    rows = ("FIRE-TOTAL PRIVATE EQUITY 2,103.61 8.97 9.69 6.08 Apr-01-04 "
            "FIRE-TOTAL PRIVATE REAL ESTATE 1,455.62 6.21 4.17 (1.03) Apr-01-04")
    assert printed_near_label("Private Equity", 9.69, rows)
    assert not printed_near_label("Private Equity", 4.17, rows)          # the next row's figure


def test_a_table_row_is_dated_by_its_label_when_the_label_has_a_date(session):
    plans(session, "nystrs")
    session.add(PlanAssetClassHorizon(
        plan_id="nystrs", asset_class="private_equity", horizon_key="annual", return_pct=13.6,
        as_of_date=date(2026, 10, 28), period_end="2026Q2", source="board_doc",
        period_label="1 Year (ended 6/30/26)"))
    session.commit()
    assert rows_for(session, "nystrs")[0]["as_of"] == date(2026, 6, 30)


def test_a_benchmark_must_be_printed_below_the_row_not_on_it():
    """Fire's hedge funds "23.0% against an 11.62% benchmark": 11.62 was the
    fund's own three-year return, two columns along. The index line said 17.89."""
    from yearnotes.performance import benchmark_printed
    table = ("FIRE-TOTAL HEDGE FUNDS* - NET MGR 933 3.73 11.37 22.98 12.62 22.98 11.62 7.35 07/01/2011 "
             "HFRI FUND OF FUNDS COMPOSITE INDEX + 1% 8.09 17.89 9.24 8.09 17.89 11.80")
    assert benchmark_printed("Hedge Funds", 17.89, table)
    assert not benchmark_printed("Hedge Funds", 11.62, table)            # on the fund's own row
    assert not benchmark_printed("Hedge Funds", 6.01, table)             # nowhere


def test_a_repeat_of_the_funds_own_row_is_not_its_benchmark():
    """The extracted text carries each table twice, plain and piped."""
    from yearnotes.performance import benchmark_printed
    twice = ("FIRE-TOTAL HEDGE FUNDS* - NET MGR 933 22.98 11.62 7.35 07/01/2011 "
             "FIRE-TOTAL HEDGE FUNDS* - NET MGR | 933 | 22.98 | 11.62 | 7.35 | 07/01/2011 "
             "HFRI FUND OF FUNDS COMPOSITE INDEX + 1% 17.89 11.80")
    assert not benchmark_printed("Hedge Funds", 11.62, twice)
    assert benchmark_printed("Hedge Funds", 17.89, twice)


def test_the_index_line_ends_at_its_excess_row():
    from yearnotes.performance import benchmark_printed
    table = ("FIRE-TOTAL HEDGE FUNDS* - NET MGR 933 22.98 11.62 07/01/2011 HFRI FUND OF FUNDS COMPOSITE "
             "INDEX + 1% 17.89 11.85 EXCESS RETURN 5.09 (0.23) FIRE-TOTAL DIRECT HEDGE FUNDS* 933 22.98 11.62")
    assert benchmark_printed("Hedge Funds", 17.89, table)
    assert not benchmark_printed("Hedge Funds", 11.62, table)
    assert not benchmark_printed("Hedge Funds", 5.09, table)             # the excess, not the index
