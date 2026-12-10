"""Writing a year note, checking it, and saving it."""
import copy
from datetime import date
from decimal import Decimal

from yearnotes import compose as compose_mod
from yearnotes import output
from yearnotes.checks import word_count
from yearnotes.compose import assemble, compose, has_content, sources_block

EMPTY_DOSSIER = {
    "plan": {"id": "fdny_pension", "name": "New York City Fire Department Pension Fund",
             "abbreviation": "FDNY Pension"},
    "window": {"start": "2025-12-09", "end": "2026-12-09", "earliest_source": None},
    "performance": {"as_of": None, "rows": []},
    "investments": {"as_of": None, "rows": [], "totals": {}},
    "ips": {"as_of": None, "items": [], "new_versions": []},
    "staffing": {"as_of": None, "items": []},
    "other": {"as_of": None, "items": []},
    "annual_report": None,
    "counts": {"documents": 0, "board_documents": 0, "unplaced": 0, "unread": 0},
    "sources": [],
}


def dossier(**changes):
    d = copy.deepcopy(EMPTY_DOSSIER)
    d["performance"] = {"as_of": "2026-07-31", "rows": [
        {"asset_class": "total", "horizon": "month", "return_pct": 0.18, "benchmark_pct": 0.53,
         "gap_pct": -0.35, "period_label": "1 Month (July 2026)", "as_of": "2026-07-31",
         "document_id": 1}]}
    d["window"]["earliest_source"] = "2025-12-20"
    d.update(changes)
    return d


def writer(*answers):
    """A stand-in for write_sections that hands back the given answers in turn."""
    calls = []

    def fake(client, d, feedback=None):
        calls.append(feedback)
        return {"performance": answers[len(calls) - 1]}, Decimal("0.01")
    return fake, calls


def test_empty_plan_still_gets_a_note():
    r = compose(None, EMPTY_DOSSIER)
    assert r.markdown.startswith(
        "# New York City Fire Department Pension Fund (FDNY Pension): year in review")
    assert "*Covers 9 December 2025 to 9 December 2026.*" in r.markdown
    # A note says what is known. A section with nothing in it is left out, heading and all.
    assert "## " not in r.markdown and "held" not in r.markdown and "recorded" not in r.markdown
    assert "*As of" not in r.markdown
    assert r.attempts == 0 and r.failures == []


def test_a_section_with_nothing_in_it_is_left_out():
    d = dossier()
    d["counts"]["board_documents"] = 4
    assert has_content("performance", d) and not has_content("staffing", d)
    body = assemble(d, {"performance": "It returned 0.18%."})
    assert "## Performance" in body and "## Staffing" not in body and "## IPS" not in body


def test_a_section_the_writer_judged_empty_is_left_out(monkeypatch):
    """The items held a standing policy and no change: the writer returns nothing."""
    d = dossier()
    d["ips"] = {"as_of": "2026-06-01", "new_versions": [],
                "items": [{"text": "Leverage limit is 65%.", "quote": "limit of 65%", "date": "2026-06-01"}]}
    monkeypatch.setattr(compose_mod, "write_sections", lambda c, d, feedback=None: (
        {"performance": "It returned 0.18%.", "ips": ""}, Decimal(0)))
    r = compose(None, d)
    assert r.failures == [] and "## Performance" in r.markdown and "## IPS" not in r.markdown


def test_a_new_ips_version_is_content():
    d = copy.deepcopy(EMPTY_DOSSIER)
    d["ips"]["new_versions"] = [{"date": "2026-06-01", "filename": "ips.pdf"}]
    assert has_content("ips", d)


def test_sections_appear_in_the_fixed_order():
    d = dossier()
    d["investments"] = {"as_of": "2026-07-31", "rows": [{"fund": "F"}], "totals": {}}
    item = {"items": [{"text": "t", "quote": "q", "date": "2026-07-31"}], "as_of": "2026-07-31"}
    d["ips"], d["staffing"], d["other"] = {**item, "new_versions": []}, dict(item), dict(item)
    body = assemble(d, {s: "Text." for s in compose_mod.SECTIONS})
    order = [body.index(h) for h in ("## Performance", "## New investments", "## IPS changes",
                                     "## Staffing changes", "## Other key developments")]
    assert order == sorted(order)
    assert "## Performance\n\n*As of 31 July 2026*\n\nText." in body


def test_earliest_source_line_only_when_late():
    assert "Earliest source held" not in assemble(dossier(), {})
    late = dossier()
    late["window"]["earliest_source"] = "2026-01-16"
    assert ("*Covers 9 December 2025 to 9 December 2026. "
            "Earliest source held: 16 January 2026.*") in assemble(late, {})


def test_mock_writer_produces_a_saved_note():
    r = compose(None, dossier())
    assert r.markdown is not None and "Mock text for Performance." in r.markdown
    assert r.attempts == 1


def test_bad_figure_is_retried_once_then_refused(monkeypatch):
    fake, calls = writer("It returned 99.9%.", "It returned 99.9%.")
    monkeypatch.setattr(compose_mod, "write_sections", fake)
    r = compose(None, dossier())
    assert r.markdown is None and r.attempts == 2 and r.cost == Decimal("0.02")
    assert calls[0] is None and "99.9%" in calls[1]
    assert any("99.9%" in f for f in r.failures)


def test_too_long_is_retried_once_then_refused(monkeypatch):
    long_text = " ".join(["word"] * 600)
    fake, calls = writer(long_text, long_text)
    monkeypatch.setattr(compose_mod, "write_sections", fake)
    r = compose(None, dossier())
    assert r.markdown is None and r.attempts == 2
    assert "500" in calls[1] and any("words" in f for f in r.failures)


def test_second_attempt_can_succeed(monkeypatch):
    fake, calls = writer("It returned 99.9%.", "The fund returned 0.18% in July, 0.35 points behind.")
    monkeypatch.setattr(compose_mod, "write_sections", fake)
    r = compose(None, dossier())
    assert r.attempts == 2 and r.failures == []
    assert "0.35 points behind" in r.markdown


def test_a_section_the_writer_left_out_is_a_failure(monkeypatch):
    monkeypatch.setattr(compose_mod, "write_sections",
                        lambda c, d, feedback=None: ({}, Decimal(0)))
    r = compose(None, dossier())
    assert r.markdown is None and any("Performance" in f for f in r.failures)


def test_sources_are_outside_the_word_count(monkeypatch):
    d = dossier(sources=[{"document_id": i, "date": "2026-07-29", "filename": f"f{i}.pdf",
                          "url": f"https://example.org/{i}"} for i in range(200)])
    fake, _ = writer(" ".join(["word"] * 400))
    monkeypatch.setattr(compose_mod, "write_sections", fake)
    r = compose(None, d)
    assert r.markdown is not None and word_count(r.markdown) > 500
    assert "- 29 July 2026: [f0.pdf](https://example.org/0)" in sources_block(d)


def test_writer_answer_is_read_from_json():
    assert compose_mod.parse_sections(
        'Here you go:\n```json\n{"performance": " Text. ", "bogus": "x", "ips": 3}\n```') == {
        "performance": "Text."}


def test_save_writes_markdown_and_pdf(tmp_path):
    md, pdf = output.save("nystrs", date(2026, 12, 9), "T", "# T\n\nbody", tmp_path / "out")
    assert md.name == "nystrs_2026-12-09.md" and md.read_text(encoding="utf-8") == "# T\n\nbody"
    assert pdf.name == "nystrs_2026-12-09.pdf" and pdf.read_bytes()[:4] == b"%PDF"


# --- found on the first real run, 2026-12-09 ---------------------------------

def test_writer_is_given_a_target_well_under_the_room_left():
    """Two of four notes came back ~90 words over, twice. Models count words badly,
    so the target is set at 80% of the room and the hard limit is stated too."""
    d = dossier()
    room = 500 - word_count(assemble(d, {}))
    prompt = compose_mod.build_prompt(d)
    assert f"Aim for about {int(room * 0.8)} words" in prompt
    assert f"must not exceed {room} words" in prompt
    assert "performance" in prompt and '"return_pct": 0.18' in prompt


def test_retry_tells_the_writer_how_long_each_section_was(monkeypatch):
    long_text = " ".join(["word"] * 600)
    fake, calls = writer(long_text, long_text)
    monkeypatch.setattr(compose_mod, "write_sections", fake)
    compose(None, dossier())
    assert "performance 600 words" in calls[1]
    assert "- x" in compose_mod.build_prompt(dossier(), feedback="- x")


def test_writer_is_told_a_standing_policy_is_not_a_change():
    assert "not a change" in compose_mod._SYSTEM and "empty string" in compose_mod._SYSTEM


def _sentences(n, words_each=10):
    return " ".join("Alpha " + " ".join(["word"] * (words_each - 2)) + f" end{i}." for i in range(n))


def test_a_note_still_too_long_after_the_retry_is_trimmed_by_sentence(monkeypatch):
    """The writer overshot its target on every attempt of the first real runs.
    After the one retry, code drops closing sentences until the note fits."""
    text = _sentences(60)                                  # 600 words in 60 sentences
    fake, calls = writer(text, text)
    monkeypatch.setattr(compose_mod, "write_sections", fake)
    r = compose(None, dossier())
    assert r.markdown is not None and r.attempts == 2 and r.trimmed > 0
    body = r.markdown.split("## Sources")[0]
    assert word_count(body) <= 500
    assert "end0." in body and "end59." not in body        # the opening survives, the tail goes


def test_trimming_takes_from_the_longest_section_first():
    d = dossier()
    d["investments"] = {"as_of": "2026-07-31", "rows": [{"fund": "F"}], "totals": {}}
    texts, removed = compose_mod.trim_to_limit(
        d, {"performance": _sentences(40), "investments": _sentences(12)})
    assert removed > 0 and word_count(assemble(d, texts)) <= 500
    assert texts["investments"] == _sentences(12)          # the short section is untouched
    assert texts["performance"].endswith(".")


def test_a_bad_figure_is_never_trimmed_into_acceptance(monkeypatch):
    text = "It returned 99.9%. " + _sentences(60)
    fake, _ = writer(text, text)
    monkeypatch.setattr(compose_mod, "write_sections", fake)
    r = compose(None, dossier())
    assert r.markdown is None and any("99.9%" in f for f in r.failures)


def test_prompt_gives_each_section_a_cap():
    d = dossier()
    d["investments"] = {"as_of": "2026-07-31", "rows": [{"fund": "F"}], "totals": {}}
    prompt = compose_mod.build_prompt(d)
    caps = compose_mod.section_caps(d)
    assert set(caps) == {"performance", "investments"}
    assert sum(caps.values()) <= int((500 - word_count(assemble(d, {}))) * 0.8)
    assert f"performance: at most {caps['performance']} words" in prompt


def test_writer_is_told_how_to_treat_a_commitment_with_no_amount():
    assert "no amount" in compose_mod._SYSTEM and '"sized" commitments only' in compose_mod._SYSTEM


def test_writer_is_told_not_to_date_a_figure_whose_date_is_unknown():
    assert '"date_known" is false' in compose_mod._SYSTEM


def test_writer_is_told_what_to_do_with_no_total_fund_row():
    assert "Never present an asset class's" in compose_mod._SYSTEM


def test_writer_is_told_never_to_say_what_is_missing():
    s = compose_mod._SYSTEM
    assert "Never say what is missing" in s and "None recorded" not in s and "undisclosed" in s


def test_writer_is_told_to_carry_the_documents_view_of_performance():
    assert '"commentary"' in compose_mod._SYSTEM


# --- final review, 2026-12-10 ------------------------------------------------

def test_sentences_are_not_split_inside_an_abbreviation():
    parts = compose_mod.sentences("It beat the U.S. Equity benchmark. Dr. Smith joined Acme Inc. "
                                  "Then No. 3 fund closed. It gained 1.5 billion. The end.")
    assert parts == ["It beat the U.S. Equity benchmark.", "Dr. Smith joined Acme Inc. Then No. 3 fund closed.",
                     "It gained 1.5 billion.", "The end."]


def test_a_trimmed_note_is_checked_for_figures_again(monkeypatch):
    """A cut sentence can take away the loss word that excused a figure's sign."""
    seen = []
    real = compose_mod._content_failures
    monkeypatch.setattr(compose_mod, "_content_failures",
                        lambda d, t: seen.append(1) or real(d, t))
    text = _sentences(60)
    fake, _ = writer(text, text)
    monkeypatch.setattr(compose_mod, "write_sections", fake)
    r = compose(None, dossier())
    assert r.trimmed > 0 and len(seen) >= 4          # each attempt, the gate, and after the trim


def test_writer_is_told_commentary_figures_are_not_usable():
    assert "take the view, not the number" in compose_mod._SYSTEM
