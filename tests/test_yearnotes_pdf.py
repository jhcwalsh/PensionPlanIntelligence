"""The designed PDF: tiles and tables come from the dossier, nothing is invented."""
import copy
from datetime import date

import fitz

from tests.test_yearnotes_compose import EMPTY_DOSSIER
from yearnotes import output, pdf

RUN = date(2026, 12, 9)
LOREM = " ".join(["The fund returned what it returned over the period."] * 12)


def full():
    d = copy.deepcopy(EMPTY_DOSSIER)
    row = lambda ac, hz, r, b=None, known=True: {
        "asset_class": ac, "horizon": hz, "return_pct": r, "benchmark_pct": b,
        "as_of": "2026-07-31", "date_known": known, "document_id": 1}
    d["performance"] = {"as_of": "2026-07-31", "commentary": [], "rows": [
        row("total", "annual", 13.56, 15.43), row("total", "3y", 10.75, 12.83),
        row("total", "10y", 8.76), row("total", "quarter", 2.77),
        row("private_equity", "annual", 9.69), row("hedge_funds", "annual", 23.0, 11.62),
        row("real_estate", "annual", 4.17, known=False)]}
    d["investments"] = {"as_of": "2026-09-23", "rows": [{"fund": "F"}], "totals": {
        "Private equity": {"count": 11, "sized": 3, "total_millions": 66.6, "unsized": 8},
        "Real assets": {"count": 7, "sized": 4, "total_millions": 1175.7, "unsized": 3},
        "Real estate": {"count": 5, "sized": 0, "total_millions": None, "unsized": 5}}}
    d["other"] = {"as_of": "2026-09-23", "items": [{"text": "t", "quote": "q", "date": "2026-09-23"}]}
    d["sources"] = [{"document_id": i, "date": "2026-09-23", "filename": f"pack-{i}.pdf",
                     "url": f"https://example.org/{i}.pdf"} for i in range(28)]
    return d


TEXTS = {"performance": LOREM, "investments": LOREM, "other": LOREM}


def test_key_figures_come_from_the_total_fund_rows():
    tiles = pdf.key_figures(full())
    assert [t[0] for t in tiles] == ["13.6%", "10.8%", "8.8%", "23"]
    assert "1 year to 31 Jul 2026" in tiles[0][1] and "Benchmark 15.4%" in tiles[0][1]
    assert "$1.2bn across the 7 with a stated size" in tiles[3][1]


def test_key_figures_fall_back_to_the_annual_report_and_never_say_what_is_missing():
    d = copy.deepcopy(EMPTY_DOSSIER)
    assert pdf.key_figures(d) == []
    d["annual_report"] = {"fiscal_year": 2025, "returns": [
        {"scope": "total_fund", "period": "1y", "return_pct": 10.6, "benchmark_pct": 12.4},
        {"scope": "Domestic Equity", "period": "1y", "return_pct": 14.4, "benchmark_pct": 14.5}]}
    assert pdf.key_figures(d) == [("10.6%", "Total fund, 1 year, FY2025 annual report<br/>Benchmark 12.4%")]


def test_performance_table_is_one_year_returns_of_known_date_in_reading_order():
    assert pdf.performance_table(full()) == [
        ["Total fund", "13.6%", "15.4%", "31 Jul 2026"],
        ["Private equity", "9.7%", "", "31 Jul 2026"],
        ["Hedge funds", "23.0%", "11.6%", "31 Jul 2026"]]


def test_commitments_table_leaves_an_unsized_class_blank_not_zero():
    assert pdf.commitments_table(full()) == [
        ["Real assets", "7", "$1.2bn"], ["Private equity", "11", "$67m"], ["Real estate", "5", ""]]


def test_render_is_two_pages_at_most_and_carries_the_plan_and_only_written_sections():
    data = pdf.render(full(), TEXTS, RUN)
    with fitz.open(stream=data, filetype="pdf") as doc:
        text = "\n".join(page.get_text() for page in doc)
        assert doc.page_count <= 2
    assert "New York City Fire Department Pension Fund" in text
    assert "PERFORMANCE" in text and "OTHER KEY DEVELOPMENTS" in text and "SOURCES" in text
    assert "PEOPLE" not in text and "INVESTMENT POLICY" not in text
    assert "pack-27.pdf" in text and "Prepared 9 December 2026" in text


def test_render_survives_an_empty_dossier_and_markup_in_prose():
    assert pdf.render(copy.deepcopy(EMPTY_DOSSIER), {}, RUN)[:4] == b"%PDF"
    d = full()
    assert pdf.render(d, {"performance": "R&D <b>rose</b> 5% & fell."}, RUN)[:4] == b"%PDF"


def test_save_uses_the_designed_pdf_when_given_the_dossier(tmp_path):
    md, out = output.save("fdny_pension", RUN, "T", "# T\n\nbody", tmp_path,
                          dossier=full(), texts=TEXTS)
    with fitz.open(out) as doc:
        assert "Year in review" in doc[0].get_text()


def test_performance_table_drops_stale_rows_and_names_every_class():
    d = full()
    d["performance"]["rows"].append({"asset_class": "public_equity_global", "horizon": "annual",
                                     "return_pct": 14.5, "benchmark_pct": None, "as_of": "2025-12-31",
                                     "date_known": True, "document_id": 1})
    assert "Global equity" not in [r[0] for r in pdf.performance_table(d)]    # seven months behind
    for key in ("hedge_funds_absolute_return", "real_assets_infrastructure", "fixed_income_credit",
                "public_equity_non_us", "private_credit"):
        assert "_" not in pdf.class_name(key) and pdf.class_name(key)[0].isupper()
    assert pdf.class_name("hedge_funds_absolute_return") == "Hedge funds"


def test_prose_is_read_back_out_of_a_saved_note():
    from yearnotes.compose import assemble, sections_from_markdown, sources_block
    d = full()
    md = assemble(d, TEXTS) + "\n" + sources_block(d)
    assert sections_from_markdown(md) == TEXTS


def test_render_flag_rebuilds_the_pdf_from_the_saved_note_without_a_model(session, tmp_path, monkeypatch):
    """A layout change should not mean paying to rewrite a note that has not changed."""
    from scripts.build_plan_notes import main
    from tests.yearnotes_helpers import plans
    from yearnotes.compose import assemble
    plans(session, "nystrs", "fdny_pension")
    monkeypatch.setattr("summarizer._get_client", lambda: (_ for _ in ()).throw(AssertionError("paid")))
    d = full()
    d["investments"] = {"as_of": None, "rows": [], "totals": {}}
    d["other"] = {"as_of": None, "items": []}
    monkeypatch.setattr("yearnotes.dossier.build_dossier", lambda s, p, r: d)
    (tmp_path / "nystrs_2026-12-09.md").write_text(
        assemble(d, {"performance": "Kept prose about performance."}), encoding="utf-8")
    assert main(["nystrs", "fdny_pension", "--render", "--out", str(tmp_path), "--date", "2026-12-09"]) == 1
    with fitz.open(tmp_path / "nystrs_2026-12-09.pdf") as doc:
        assert "Kept prose about performance." in doc[0].get_text().replace("\n", " ")
    assert not (tmp_path / "fdny_pension_2026-12-09.pdf").exists()       # no saved note: nothing to render


def test_performance_table_names_a_row_as_its_document_did():
    d = full()
    d["performance"]["rows"].append({"asset_class": "public_equity_non_us", "horizon": "annual",
                                     "return_pct": 36.86, "benchmark_pct": None, "as_of": "2026-07-31",
                                     "date_known": True, "document_id": 1,
                                     "source_label": "NYCERS-TOTAL EMERGING MARKETS"})
    names = [r[0] for r in pdf.performance_table(d)]
    assert "Emerging markets" in names and "Non-US equity" not in names
    assert pdf.row_name({"asset_class": "private_equity", "source_label": "Private Equity"}) == "Private equity"
    assert pdf.row_name({"asset_class": "total", "source_label": "TOTAL FIRE"}) == "Total fund"
