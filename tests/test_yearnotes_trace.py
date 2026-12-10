"""Tracing a note's figures back to the words of its source documents."""
from yearnotes.trace import trace

TEXTS = {7: "TOTAL FIRE 24,860.90 100.00 0.15 2.77 13.56 10.75 Policy Benchmark 15.43",
         9: "Committed $256.5 million to KKR. Contribution set at $3,775,915,333. (0.4) for the quarter."}


def test_figures_are_found_in_the_source_text_with_their_surroundings():
    rows = trace("It returned 13.56% against 15.43%, committed $256.5 million and "
                 "set a contribution of $3,775,915,333; it fell 0.4%.", TEXTS)
    assert [(r["figure"], r["documents"]) for r in rows] == [
        ("13.56%", [7]), ("15.43%", [7]), ("$256.5 million", [9]), ("$3,775,915,333", [9]), ("0.4%", [9])]
    assert "TOTAL FIRE" in rows[0]["snippet"]


def test_a_figure_in_no_source_is_reported_unfound():
    rows = trace("It returned 99.9% and committed $816 million.", TEXTS)
    assert [(r["figure"], r["documents"]) for r in rows] == [("99.9%", []), ("$816 million", [])]


def test_a_number_is_not_found_inside_a_longer_number():
    assert trace("It returned 3.5%.", {1: "13.56 and 3.56 and 23.5"})[0]["documents"] == []
    assert trace("It returned 3.5%.", {1: "was 3.5 pct"})[0]["documents"] == [1]
    assert trace("It returned 10.5%.", {1: "10.50%"})[0]["documents"] == [1]
