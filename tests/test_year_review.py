"""The corpus-wide year review: statistics, the number check, the command."""
from datetime import date

import pytest

from database import FundCommitment, Plan, PlanAssetClassHorizon
from scripts.build_year_review import main
from tests.yearnotes_helpers import doc
from yearreview import compose, data

RUN = date(2026, 12, 14)
LONG = "The Board approved the hiring of Jane Doe as Chief Investment Officer. " * 20


def _plans(session, n):
    for i in range(n):
        session.add(Plan(id=f"p{i}", name=f"Plan {i}", abbreviation=f"P{i}", state="NY",
                         aum_billions=1.0))
    session.commit()


def _ret(session, plan, value, cls="total", pe="2026Q2", horizon="annual"):
    session.add(PlanAssetClassHorizon(plan_id=plan, asset_class=cls, horizon_key=horizon,
                                      return_pct=value, period_end=pe, source="board_doc",
                                      as_of_date=date(2026, 6, 30)))


@pytest.fixture()
def seeded(session):
    _plans(session, 12)
    for i in range(12):
        _ret(session, f"p{i}", 10.0 + i)                    # 10..21, median 15.5
    for i in range(3):
        _ret(session, f"p{i}", 5.0 + i, cls="private_equity")
    _ret(session, "p0", 73.0, pe="2026Q3")                  # implausible, set aside
    _ret(session, "p1", 9.0, pe="2025Q4")
    for i, amount in enumerate((100.0, 250.0, None)):
        session.add(FundCommitment(plan_id=f"p{i}", manager_canonical="KKR",
                                   fund_name_raw="KKR Fund X", asset_class="private_equity",
                                   amount_millions=amount, status="approved",
                                   first_seen="2026-05-01"))
    session.add(FundCommitment(plan_id="p0", manager_canonical="Staff", fund_name_raw=None,
                               asset_class="private_credit", amount_millions=12900.0,
                               status="approved", first_seen="2026-05-01"))
    session.add(FundCommitment(plan_id="p0", manager_canonical="KKR", fund_name_raw="Old",
                               asset_class="private_equity", amount_millions=1.0,
                               status="approved", first_seen="2024-05-01"))
    session.commit()
    doc(session, "p0", "minutes.pdf", doc_type="minutes", meeting=date(2026, 7, 29),
        text=LONG, pages=10)
    return session


def test_year_ends_are_grouped_separately_and_small_groups_are_not_quotable(seeded):
    d = data.build(seeded, RUN)
    groups = {g["period_end"]: g for g in d["returns"]["groups"]}
    june = groups["2026Q2"]
    assert june["period"] == "year to 30 June 2026"
    assert june["total_fund"]["plans"] == 12 and june["total_fund"]["median_pct"] == 15.5
    assert june["total_fund"]["quotable"] is True
    assert groups["2025Q4"]["total_fund"]["quotable"] is False
    assert "2026Q3" not in groups                           # its only figure was 73%
    assert d["returns"]["rows_dropped_as_implausible_or_mislabelled"] == 1
    pe = june["asset_classes"][0]
    assert (pe["asset_class"], pe["plans"], pe["quotable"]) == ("Private equity", 3, False)


def test_no_best_or_worst_plan_is_ever_in_the_dossier(seeded):
    d = data.build(seeded, RUN)
    assert "lowest" not in str(d["returns"]) and "highest" not in str(d["returns"])


def test_commitments_count_named_funds_in_the_window_only(seeded):
    c = data.build(seeded, RUN)["commitments"]
    assert c["total"] == {"commitments": 3, "plans": 3, "with_an_amount": 2,
                          "amount_millions": 350.0}
    assert [q["quarter"] for q in c["by_quarter"]] == ["2026Q2"]
    assert c["by_quarter"][0]["complete"] is True
    assert c["top_managers"][0]["manager"] == "KKR"


def test_quarters_and_whole_quarters():
    assert data.quarters(date(2025, 12, 14), RUN) == ["2025Q4", "2026Q1", "2026Q2", "2026Q3"]


def test_tables_show_only_quotable_statistics(seeded):
    d = data.build(seeded, RUN)
    table = compose.total_fund_table(d)
    assert "Year to 30 June 2026 | 12 | 15.5%" in table and "December 2025" not in table
    assert compose.asset_class_tables(d) == ""              # three plans is not a statistic


def test_a_section_with_an_unsupported_figure_is_left_out(seeded, monkeypatch):
    d = data.build(seeded, RUN)
    drafts = iter([{"total_fund": "The median return was 15.5% across 12 plans.",
                    "commitments": "Plans committed $9.9 billion."},
                   {"commitments": "Plans committed $8.8 billion."}])
    monkeypatch.setattr(compose, "write", lambda *a, **k: (next(drafts), 0))
    result = compose.compose(None, d, RUN)
    assert "15.5% across 12 plans" in result.markdown
    assert "billion" not in result.markdown and list(result.dropped) == ["commitments"]
    assert "| All | 3 | 3 | $350m |" in result.markdown    # the table stands regardless


def test_a_section_that_passes_on_the_second_asking_is_kept(seeded, monkeypatch):
    d = data.build(seeded, RUN)
    drafts = iter([{"commitments": "Plans committed $9.9 billion."},
                   {"commitments": "Three plans committed $350 million."}])
    monkeypatch.setattr(compose, "write", lambda *a, **k: (next(drafts), 0))
    result = compose.compose(None, d, RUN)
    assert "$350 million" in result.markdown and result.dropped == {}


def test_without_approve_nothing_is_spent_or_written(seeded, monkeypatch, tmp_path, capsys):
    monkeypatch.setattr("summarizer._get_client",
                        lambda: (_ for _ in ()).throw(AssertionError("client built")))
    assert main(["--date", "2026-12-14", "--out", str(tmp_path / "out")]) == 0
    out = capsys.readouterr().out
    assert "Nothing spent" in out and "awaiting a fact read: 1" in out
    assert not (tmp_path / "out").exists()


def test_approved_mock_run_writes_the_review(seeded, tmp_path, capsys):
    out_dir = tmp_path / "out"
    assert main(["--date", "2026-12-14", "--approve", "--out", str(out_dir)]) == 0
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "year_review_2026-12-14.md", "year_review_2026-12-14.pdf"]
    text = (out_dir / "year_review_2026-12-14.md").read_text(encoding="utf-8")
    assert "## Total-fund returns" in text and "## Method and coverage" in text
    assert "Fact reads: 1 documents read" in capsys.readouterr().out


# ---- added 2026-12-17: dating, house style, consultants, topics, appendix, charts


def test_an_archive_with_no_meeting_date_is_dated_by_its_filename_not_its_download(session):
    from yearnotes import sources
    _plans(session, 1)
    old = doc(session, "p0", "1.11.10_1.pdf", doc_type="minutes", downloaded=date(2026, 11, 13),
              text=LONG, pages=5)
    encoded = doc(session, "p0", "Agenda%202016%2009%2026%20Special.pdf",
                  downloaded=date(2026, 10, 19))
    year_only = doc(session, "p0", "2011AuditorsReport.pdf", downloaded=date(2026, 10, 1))
    bare = doc(session, "p0", "agenda.pdf", downloaded=date(2026, 10, 23))
    assert sources.doc_date(old) == date(2010, 1, 11)
    assert sources.doc_date(encoded).year == 2016           # "%20"-separated: the year at least
    assert sources.doc_date(year_only) == date(2011, 12, 31)
    assert sources.doc_date(bare) == date(2026, 10, 23) and sources.is_undated(bare)
    in_window = data.plan_documents(session, date(2025, 12, 14), RUN)["p0"]
    assert [d.filename for d in in_window] == ["agenda.pdf"]


def test_an_undated_document_gives_the_review_no_facts(session, monkeypatch):
    _plans(session, 1)
    bare = doc(session, "p0", "agenda.pdf", downloaded=date(2026, 10, 23), text=LONG, pages=5)
    dated = doc(session, "p0", "minutes.pdf", doc_type="minutes", meeting=date(2026, 7, 29),
                text=LONG, pages=5)
    fact = {"category": "other", "text": "The Board hired Meketa as general consultant.",
            "quote": "hired Meketa", "date": date(2026, 7, 29)}
    monkeypatch.setattr(data.facts, "facts_for", lambda s, docs: [
        {**fact, "document_id": d.id} for d in docs])
    got = data.all_facts(session, {"p0": [bare, dated]}, {"p0": "P0"})
    assert got["undated_documents_left_out"] == 1
    assert [i["document_id"] for i in got["consultants"]["items"]] == [dated.id]
    assert got["other"]["items"] == []                      # the consultant fact moved


def test_house_style_puts_percent_signs_and_dollar_signs_in():
    styled = compose.house_style("a median of 14.27 per cent, 9 percent, and 60.8 billion "
                                 "dollars across 12 plans; ten million dollars; $5 million")
    assert styled == ("a median of 14.27%, 9%, and $60.8 billion across 12 plans; "
                      "ten million dollars; $5 million")


def test_consultant_rows_must_name_a_firm_the_cited_fact_names():
    dossier = {"facts": {"consultants": {"items": [
        {"ref": 7, "plan": "SDCERS", "date": "2026-08-12",
         "text": "SDCERS issued an RFP for a general investment consultant; Aon is incumbent.",
         "quote": "RFP for general investment consultant"}]}}}
    rows = [{"ref": 7, "consultant": "Aon", "role": "General consultant",
             "change": "Search under way"},
            {"ref": 7, "consultant": "Meketa", "role": "General", "change": "Hired"},
            {"ref": 9, "consultant": "Aon", "role": "General", "change": "Hired"},
            {"ref": 7, "consultant": "Aon", "role": "General", "change": "Promoted"}]
    table = compose.consultant_table(dossier, rows)
    assert "| SDCERS | 12 August 2026 | Aon | General consultant | Search under way |" in table
    assert "Meketa" not in table and table.count("\n") == 2


def test_topics_count_plans_by_theme_and_collect_what_was_said_about_ai(session):
    import json as _json
    from database import Summary
    _plans(session, 2)
    a = doc(session, "p0", "a.pdf", doc_type="minutes", meeting=date(2026, 5, 1))
    b = doc(session, "p1", "b.pdf", doc_type="minutes", meeting=date(2026, 6, 1))
    session.add(Summary(document_id=a.id, key_topics=_json.dumps(["AI policy approval",
                                                                 "Private credit pacing"]),
                        summary_text="The board said little. It adopted an AI policy for staff."))
    session.add(Summary(document_id=b.id, key_topics=_json.dumps(["Private credit search"]),
                        summary_text="Staff retained the manager."))
    session.commit()
    t = data.topics(session, {"p0": [a], "p1": [b]}, {"p0": "P0", "p1": "P1"})
    themes = {x["theme"]: x["plans"] for x in t["themes"]}
    assert themes["Private credit"] == 2 and themes["Artificial intelligence"] == 1
    assert [i["text"] for i in t["ai"]["items"]] == ["It adopted an AI policy for staff."]
    assert t["ai"]["plans_with_a_mention"] == 1


def test_the_review_carries_an_appendix_row_per_plan_and_the_writer_never_sees_it(seeded):
    d = data.build(seeded, RUN)
    row = next(r for r in d["appendix"]["rows"] if r["plan"] == "P0")
    assert row["board_documents"] == 1 and row["return_year_ends"] == ["2026Q2"]
    assert row["commitments"] == 1
    assert "appendix" not in compose.for_writer(d)
    text = compose.assemble(d, {}, RUN)
    assert "## Appendix: fund sources" in text and "| P0 | NY | $1.0bn | 1 | 1 |" in text
    assert "<!-- chart: total_fund -->" in text


def test_charts_are_drawn_and_table_headers_print_white(seeded):
    from yearreview import charts
    from insights.render import markdown_to_pdf_bytes
    d = data.build(seeded, RUN)
    figures = charts.build(d)
    assert {"total_fund", "commitments_by_class", "commitments_by_quarter"} <= set(figures)
    pdf = markdown_to_pdf_bytes("T", "17 December 2026", compose.assemble(d, {}, RUN),
                                figures=figures)
    assert pdf[:4] == b"%PDF"
    import fitz
    page = fitz.open(stream=pdf, filetype="pdf")[0]
    spans = [s for b in page.get_text("dict")["blocks"] for l in b.get("lines", [])
             for s in l["spans"]]
    head = next(s for s in spans if s["text"].strip() == "Plans")
    assert head["color"] == 0xFFFFFF
    assert not any("chart:" in s["text"] for s in spans)
