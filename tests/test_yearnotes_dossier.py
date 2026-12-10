"""The dossier a year note is written from."""
import json
from datetime import date
from decimal import Decimal

from database import (CafrExtract, CafrPerformance, FundCommitment, IpsDocument,
                      PlanAssetClassHorizon)
from tests.yearnotes_helpers import POLICE_REPORT, RUN, doc, dt, plans
from yearnotes import facts
from yearnotes.dossier import build_dossier

LONG = "The Board approved the hiring of Jane Doe as Chief Investment Officer. " * 20
COMP = "nycrs_comptroller"


def minutes(session, name, meeting, text=LONG):
    return doc(session, "nystrs", name, doc_type="minutes", meeting=meeting, text=text, pages=5)


def read(session, docs):
    facts.read_pending(session, None, docs, budget=Decimal("5"))


def ips(session, plan_id, content_hash, fetched):
    session.add(IpsDocument(plan_id=plan_id, content_hash=content_hash,
                            url=f"https://example.org/{content_hash}.pdf",
                            filename=f"{content_hash}.pdf", fetched_at=dt(fetched)))
    session.commit()


def test_dossier_is_json_serialisable(session):
    m = minutes(session, "m.pdf", date(2026, 7, 29))
    read(session, [m])
    d = build_dossier(session, "nystrs", RUN)
    json.dumps(d)
    assert d["plan"] == {"id": "nystrs", "name": "New York State Teachers' Retirement System",
                         "abbreviation": "NYSTRS"}
    assert d["window"] == {"start": "2025-12-09", "end": "2026-12-09",
                           "earliest_source": "2026-07-29"}


def test_empty_plan_gives_empty_sections_not_an_error(session):
    plans(session, "fdny_pension")
    d = build_dossier(session, "fdny_pension", RUN)
    assert d["performance"] == {"as_of": None, "rows": [], "commentary": []}
    assert d["investments"] == {"as_of": None, "rows": [], "totals": {}}
    assert d["ips"] == {"as_of": None, "items": [], "new_versions": []}
    assert d["staffing"] == {"as_of": None, "items": []} == d["other"]
    assert d["annual_report"] is None and d["sources"] == []
    assert d["counts"] == {"documents": 0, "board_documents": 0, "unplaced": 0, "unverified_rows": 0, "unverified_benchmarks": 0, "unread": 0}
    assert d["window"]["earliest_source"] is None


def test_section_as_of_is_its_newest_item(session):
    old, new = minutes(session, "old.pdf", date(2026, 1, 28)), minutes(session, "new.pdf", date(2026, 10, 28))
    read(session, [old, new])
    d = build_dossier(session, "nystrs", RUN)
    assert d["other"]["as_of"] == "2026-10-28" and len(d["other"]["items"]) == 2
    assert d["staffing"]["as_of"] is None


def test_performance_and_investments_sections(session):
    plans(session, "nystrs")
    session.add(PlanAssetClassHorizon(
        plan_id="nystrs", asset_class="total", horizon_key="annual", return_pct=10.2,
        as_of_date=date(2026, 6, 30), period_end="2026Q2", source="board_doc"))
    session.add(FundCommitment(plan_id="nystrs", manager_canonical="KKR", fund_name_raw="Fund XIV",
                               asset_class="private_equity", amount_millions=256.5,
                               status="approved", first_seen="2026-03-01"))
    session.commit()
    d = build_dossier(session, "nystrs", RUN)
    assert d["performance"]["as_of"] == "2026-06-30"
    assert d["performance"]["rows"][0]["return_pct"] == 10.2
    assert d["investments"]["as_of"] == "2026-03-01"
    assert d["investments"]["rows"][0]["asset_class"] == "Private equity"
    assert d["investments"]["totals"] == {
        "Private equity": {"count": 1, "sized": 1, "total_millions": 256.5, "unsized": 0}}


def test_first_ips_version_is_not_a_change(session):
    plans(session, "nystrs")
    ips(session, "nystrs", "a" * 64, date(2026, 6, 1))
    assert build_dossier(session, "nystrs", RUN)["ips"]["new_versions"] == []


def test_second_ips_version_in_window_is_listed(session):
    plans(session, "nystrs")
    ips(session, "nystrs", "a" * 64, date(2025, 6, 1))
    ips(session, "nystrs", "b" * 64, date(2026, 6, 1))
    d = build_dossier(session, "nystrs", RUN)
    assert d["ips"]["new_versions"] == [{"date": "2026-06-01", "filename": "b" * 64 + ".pdf"}]
    assert d["ips"]["as_of"] == "2026-06-01"


def test_sources_list_only_documents_that_supplied_something(session):
    used = minutes(session, "used.pdf", date(2026, 7, 29))
    minutes(session, "unread.pdf", date(2026, 8, 1))
    read(session, [used])
    d = build_dossier(session, "nystrs", RUN)
    assert [s["filename"] for s in d["sources"]] == ["used.pdf"]
    assert d["sources"][0] == {"document_id": used.id, "date": "2026-07-29",
                               "filename": "used.pdf", "url": used.url}


def test_unread_counts_documents_without_a_fact_read(session):
    a = minutes(session, "a.pdf", date(2026, 7, 29))
    minutes(session, "b.pdf", date(2026, 8, 1))
    doc(session, "nystrs", "acfr.pdf", doc_type="cafr", meeting=date(2026, 10, 12))
    read(session, [a])
    assert build_dossier(session, "nystrs", RUN)["counts"] == {
        "documents": 3, "board_documents": 2, "unplaced": 0, "unverified_rows": 0, "unverified_benchmarks": 0, "unread": 1}


def test_city_fund_counts_unplaced_comptroller_documents(session):
    plans(session)
    doc(session, COMP, "ACFR-2025.pdf", doc_type="cafr", meeting=date(2026, 4, 1))
    doc(session, COMP, POLICE_REPORT, doc_type="performance")
    d = build_dossier(session, "nycppf", RUN)
    assert d["counts"]["unplaced"] == 1 and d["counts"]["documents"] == 1


def test_annual_report_carries_the_latest_years_returns(session):
    plans(session, "nystrs")
    for fy, ret in ((2025, 11.5), (2026, 9.7)):
        ex = CafrExtract(plan_id="nystrs", fiscal_year=fy)
        ex.performance.append(CafrPerformance(scope="total_fund", period="fy", return_pct=ret,
                                              benchmark_return_pct=9.0))
        ex.performance.append(CafrPerformance(scope="Private Equity", period="fy", return_pct=None))
        session.add(ex)
    session.commit()
    assert build_dossier(session, "nystrs", RUN)["annual_report"] == {
        "fiscal_year": 2026,
        "returns": [{"scope": "total_fund", "period": "fy", "return_pct": 9.7,
                     "benchmark_pct": 9.0}]}


def test_performance_as_of_ignores_figures_whose_date_is_only_a_meeting_date():
    from yearnotes.dossier import performance_as_of
    rows = [{"as_of": date(2026, 7, 31), "date_known": True},
            {"as_of": date(2026, 9, 23), "date_known": False}]
    assert performance_as_of(rows) == "2026-07-31"
    assert performance_as_of(rows[1:]) == "2026-09-23"
    assert performance_as_of([]) is None


def test_performance_commentary_keeps_views_and_drops_labels(session):
    """A summary's note on a figure is often just the benchmark's name. Only a
    note that says how something did, or why, is carried to the writer."""
    import json
    from database import Summary
    plans(session, "nystrs")
    d1 = doc(session, "nystrs", "oct.pdf", doc_type="minutes", meeting=date(2026, 10, 28))
    session.add(Summary(document_id=d1.id, performance_data=json.dumps([
        {"asset_class": "Total CRE Equity Portfolio", "period": "1 Year", "return_pct": 0.3,
         "benchmark_pct": 4.1, "note": "Underperformed NCREIF-ODCE; driven by office exposure"},
        {"asset_class": "Total Fund", "period": "1 Month", "return_pct": 0.6, "note": "Policy Benchmark"},
        {"asset_class": "Total Fund", "period": "FY2026", "return_pct": None,
         "note": "FY2026 return not finalized at time of report"},
        {"asset_class": "PE", "period": "1 Year", "return_pct": 8.2, "note": None}])))
    session.commit()
    c = build_dossier(session, "nystrs", RUN)["performance"]["commentary"]
    assert c == [{"asset_class": "Total CRE Equity Portfolio", "period": "1 Year",
                  "date": "2026-10-28", "document_id": d1.id,
                  "note": "Underperformed NCREIF-ODCE; driven by office exposure"}]


def test_commentary_reaches_the_writer_without_its_figures():
    from yearnotes.dossier import view_only
    assert view_only("Underperformed policy index by 207 basis points") == "Underperformed policy index"
    assert view_only("Outperformed index by 16 bps; 4.2% over 3 years") == "Outperformed index"
    assert view_only("Net IRR; 3yr 6.2%, 5yr 6.7%; underperformed Russell 3000+300bp benchmark by -1760bps 1yr") \
        == "underperformed Russell 3000+300bp benchmark"
    assert view_only("driven by office/life science exposure and cold storage") \
        == "driven by office/life science exposure and cold storage"
    assert view_only("Exceeded benchmark by 0.12% for the month") == "Exceeded benchmark for the month"
    assert view_only("3yr 10.6%, 5yr 11.0%") is None


def test_a_fact_whose_paraphrase_has_a_figure_its_quote_lacks_is_given_as_the_quote(session):
    """The check trusts only the verified quote, so the writer must not be shown
    a figure it would then be refused for using."""
    from yearnotes.dossier import shown_text
    assert shown_text({"text": "Fees fell to $17.9 million.", "quote": "fees were reduced"}) == "fees were reduced"
    assert shown_text({"text": "The rate fell to 9.59%.", "quote": "rate decreased to 9.59%"}) \
        == "The rate fell to 9.59%."
    assert shown_text({"text": "Jane Doe was hired on 3 March 2026.", "quote": "hiring of Jane Doe"}) \
        == "Jane Doe was hired on 3 March 2026."


def test_commentary_that_cannot_be_trusted_is_dropped(session):
    """The Fire note said the fund "outperformed its benchmark fiscal year-to-date" on the
    strength of a summary that had swapped return and benchmark. The total fund's view is
    left to the checked rows, and a view its own figures contradict is dropped."""
    import json
    from database import Summary
    plans(session, "nystrs")
    d1 = doc(session, "nystrs", "oct.pdf", doc_type="minutes", meeting=date(2026, 10, 28))
    session.add(Summary(document_id=d1.id, performance_data=json.dumps([
        {"asset_class": "Total Fund", "period": "FYTD", "return_pct": 15.74, "benchmark_pct": 13.98,
         "note": "Outperformed benchmark"},
        {"asset_class": "Total Fund (Police)", "period": "FY", "return_pct": 12.7, "note": "underperformed benchmark"},
        {"asset_class": "Real Estate", "period": "1 Year", "return_pct": 0.3, "benchmark_pct": 4.1,
         "note": "Outperformed the benchmark"},
        {"asset_class": "Hedge Funds", "period": "1 Year", "return_pct": 9.0, "benchmark_pct": 4.0,
         "note": "Underperformed peers; lagged the index"},
        {"asset_class": "Private Equity", "period": "1 Year", "return_pct": 9.0, "benchmark_pct": 4.0,
         "note": "Outperformed, driven by buyouts"}])))
    session.commit()
    c = build_dossier(session, "nystrs", RUN)["performance"]["commentary"]
    assert [(x["asset_class"], x["note"]) for x in c] == [("Private Equity", "Outperformed, driven by buyouts")]


def test_an_asset_class_figure_not_printed_beside_its_label_is_left_out(session):
    """The number check cannot see a figure filed under the wrong name. This can:
    a row is kept only if its document prints the number next to the label."""
    import json
    from database import Summary
    from tests.yearnotes_helpers import FIRE_REPORT
    text = ("FIRE-TOTAL FIRE 24,860.90 100.00 0.15 2.77 13.56 10.75 " + "filler " * 80 +
            "FIRE-TOTAL DOMESTIC EQUITY 7,052.27 20.78 18.17 " + "filler " * 80 +
            "FIRE-TOTAL EMERGING MARKETS 500.00 36.86 ")
    report = doc(session, "nycrs_comptroller", FIRE_REPORT, doc_type="performance", text=text)
    session.add(Summary(document_id=report.id, performance_data=json.dumps([
        {"asset_class": "Total Fund", "period": "1 Year", "return_pct": 13.56},
        {"asset_class": "Domestic Equity", "period": "1 Year", "return_pct": 20.78},
        {"asset_class": "Private Equity", "period": "1 Year", "return_pct": 36.86}])))
    session.commit()
    plans(session, "fdny_pension")
    d = build_dossier(session, "fdny_pension", RUN)
    assert [(r["asset_class"], r["return_pct"]) for r in d["performance"]["rows"]] == [
        ("total", 13.56), ("public_equity_us", 20.78)]
    assert d["counts"]["unverified_rows"] == 1


def test_an_unsupported_benchmark_is_blanked_and_the_return_kept(session):
    import json
    from database import Summary
    from tests.yearnotes_helpers import FIRE_REPORT
    text = ("FIRE-TOTAL HEDGE FUNDS* - NET MGR 933 3.73 22.98 11.62 7.35 07/01/2011 "
            "HFRI FUND OF FUNDS COMPOSITE INDEX + 1% 8.09 17.89 9.24")
    report = doc(session, "nycrs_comptroller", FIRE_REPORT, doc_type="performance", text=text)
    session.add(Summary(document_id=report.id, performance_data=json.dumps([
        {"asset_class": "Hedge Funds", "period": "1 Year", "return_pct": 22.98, "benchmark_pct": 11.62}])))
    session.commit()
    plans(session, "fdny_pension")
    d = build_dossier(session, "fdny_pension", RUN)
    assert [(r["return_pct"], r["benchmark_pct"]) for r in d["performance"]["rows"]] == [(22.98, None)]
    assert d["counts"]["unverified_benchmarks"] == 1


def test_a_benchmarks_spread_is_not_left_to_be_read_as_a_margin():
    """ "Outperformed HFRI FOF Conservative Index +1%" names the benchmark (index
    plus 1%). The Fire note said the fund beat the index "by about 1%"."""
    from yearnotes.dossier import view_only
    assert view_only("Outperformed HFRI FOF Conservative Index +1%") == "Outperformed HFRI FOF Conservative Index"
    assert view_only("Outperformed the HFRI FoF + 100 bps benchmark") == "Outperformed the HFRI FoF benchmark"
