"""The number check and the word check."""
from yearnotes.checks import figures, pool, unmatched, word_count

D = {"performance": {"rows": [{"return_pct": -3.8, "benchmark_pct": -3.49, "gap_pct": -0.31,
                               "document_id": 4}]},
     "investments": {"rows": [{"fund": "N12 Co-Investment", "amount_millions": 256.5,
                               "document_ids": [77]}],
                     "totals": {"Private equity": {"count": 3, "total_millions": 1210.0}}}}


def test_values_match_however_they_are_written():
    for s in ("-3.8%", "−3.8%", "(3.8)%", "-3.80%", "$256.5 million", "$257 million",
              "$256.5M", "$1.21 billion", "$1.2 billion", "$1,210 million",
              "3 commitments", "0.31 points behind", "lagged by 31 bps", "fell 3.8%"):
        assert unmatched(s, D) == [], s


def test_invented_and_derived_figures_fail():
    assert unmatched("returned 4.2%", D) == ["4.2%"]
    assert unmatched("4 commitments", D) == ["4"]
    assert unmatched("a spread of 0.31 points ahead", D) == ["0.31"]
    assert unmatched("$1.3 billion", D) == ["$1.3 billion"]
    assert unmatched("returned 3.8%", D) == ["3.8%"]          # the sign is part of the figure


def test_bare_whole_numbers_are_not_matched_by_rounding():
    # 256.5 rounds to 257, but "257 funds" is a different claim from "$257 million".
    assert unmatched("257 funds", D) == ["257"]


def test_document_ids_are_not_figures_the_note_may_use():
    assert unmatched("77 managers and 4 others", D) == ["77", "4"]


def test_dates_years_horizons_and_names_are_not_figures():
    s = ("At the 29 July 2026 meeting (FY2026, Q3) the 3-year return on N12 Co-Investment, "
         "approved on July 29, 2026 and on 2026-07-29, the 1st in 2025; 10 years on, in Q1 2026 "
         "and fiscal year 2026, over 12 months")
    assert unmatched(s, D) == []


def test_numbers_inside_dossier_text_are_usable():
    d = {"other": {"items": [{"text": "The board cut the assumed return.",
                              "quote": "reduced to 6.75% from 7%; contribution of $1.9 billion",
                              "date": "2026-07-29"}]}}
    assert unmatched("It cut the assumed return to 6.75% from 7%, with $1.9 billion "
                     "($1,900 million) paid in.", d) == []
    assert unmatched("on the 29th of the month, 29 funds", d) == ["29"]


def test_word_count_ignores_markdown_markers():
    assert word_count("## Performance\n\n*As of 31 July 2026*\n\n- The fund returned 4%.") == 10
    assert word_count("") == 0


def test_rounding_is_half_up():
    assert unmatched("2.5%", {"x": 2.45}) == []
    assert unmatched("2.4%", {"x": 2.45}) == ["2.4%"]


def test_figures_are_read_with_their_scale():
    (f,) = figures("about $1.21 billion in all")
    assert (str(f.value), f.decimals, f.scale) == ("1.21", 2, "billion")


def test_pool_skips_booleans_and_none():
    assert pool({"a": True, "b": None, "c": [1.5, "x"]}) == {__import__("decimal").Decimal("1.5")}


# --- final review, 2026-12-10: ways a wrong figure could pass ----------------

def test_digits_in_filenames_and_urls_support_nothing():
    d = {"sources": [{"filename": "board_2026_06_12_pack.pdf", "date": "2026-06-12",
                      "url": "https://example.org/doc/84231/item_17.pdf"}]}
    assert unmatched("There were 12 funds, 17 managers and $84,231 million.", d) == [
        "12", "17", "$84,231 million"]


def test_a_fact_is_supported_by_its_quote_not_by_its_paraphrase():
    d = {"other": {"items": [{"text": "The rate fell to 9.59% from 12.5%.",
                              "quote": "the rate decreased to 9.59%"}]}}
    assert unmatched("The rate is 9.59%, down from 12.5%.", d) == ["12.5%"]


def test_a_scaled_figure_must_match_at_its_scale():
    d = {"investments": {"rows": [{"amount_millions": 1.2}, {"amount_millions": 1210.0}]},
         "other": {"items": [{"quote": "net position of $171.4 billion and fees of $3 million"}]}}
    assert unmatched("$1.2 billion and $171.4 billion and $3 million and $1.2 million", d) == []
    assert unmatched("$2.5 billion", {"x": 2.5}) == ["$2.5 billion"]
    assert unmatched("$171.4 million and $3 billion", d) == ["$171.4 million", "$3 billion"]
    assert unmatched("$3.8 billion", {"x": {"quote": "set at $3,775,915,333"}}) == []


def test_a_loss_word_after_the_figure_does_not_excuse_its_sign():
    d = {"r": -3.8, "gap": -1.87}
    assert unmatched("It gained 3.8%, behind its peers.", d) == ["3.8%"]
    assert unmatched("With $3.8 billion under management.", d) == ["$3.8 billion"]
    assert unmatched("It fell 3.8%, trailing its benchmark by 1.87 points.", d) == []
    assert unmatched("It underperformed by 187 basis points.", d) == []


def test_a_month_does_not_hide_the_figure_after_it():
    assert unmatched("In June 8.1% was lost; in March 1,200 members joined.", {}) == ["8.1%", "1,200"]
    assert unmatched("It may 25 million reasons.", {}) == ["25 million"]
    assert unmatched("On June 30, 2026 and March 3 and 29 July.", {}) == []


def test_commentary_lends_its_view_but_not_its_figures():
    """A summary's note said the Fire fund "outperformed" on 15.74%: the benchmark's
    figure. The writer may carry the view; a figure must still be in the rows."""
    d = {"performance": {"rows": [{"return_pct": 13.98}],
                         "commentary": [{"return_pct": 15.74, "note": "Outperformed by 207 basis points"}]}}
    assert unmatched("It returned 13.98%.", d) == []
    assert unmatched("It returned 15.74%, ahead by 207 basis points.", d) == ["15.74%", "207 basis points"]


def test_a_gap_is_signless_however_it_is_phrased():
    d = {"gap_pct": -17.3}
    for s in ("a 17.3-point shortfall", "a gap of 17.3 points", "a shortfall of 17.3 percentage points",
              "17.3 points short of its benchmark", "a deficit of 17.3 points"):
        assert unmatched(s, d) == [], s
    assert unmatched("a gain of 17.3 points", d) == ["17.3"]


def test_an_index_name_is_not_a_figure():
    for s in ("the Russell 3000", "Russell 3000 +300 bps benchmark", "S&P 500", "the MSCI ACWI",
              "Russell 1000 Growth", "Wilshire 5000", "the Bloomberg U.S. Aggregate"):
        assert unmatched(f"It lagged {s} over the period.", {}) == [], s
    assert unmatched("It lagged the Russell 3000 by 300 bps.", {}) == ["300 bps"]


def test_labels_and_periods_support_no_figure():
    d = {"performance": {"rows": [{"return_pct": 12.3, "period_label": "1 Year (as of 7/31/26)",
                                   "source_label": "Russell 3000 Composite", "period": "FY 26"}]}}
    assert unmatched("It held 26 funds, 31 managers and 3,000 names.", d) == ["26", "31", "3,000"]
