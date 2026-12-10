"""The cached re-read that finds IPS, staffing and other facts."""
import json
from datetime import date
from decimal import Decimal

from database import PlanNoteFactRead
from tests.yearnotes_helpers import POLICE_PACK, POLICE_REPORT, doc, plans
from yearnotes import facts

COMP = "nycrs_comptroller"
LONG = ("The Board approved the hiring of Jane Doe as Chief Investment Officer. " * 20)


class _Exploding:
    class messages:
        @staticmethod
        def create(**kwargs):
            raise AssertionError("a paid call was made")


EXPLODING_CLIENT = _Exploding()


def minutes(session, name="m.pdf", text=LONG, pages=10, meeting=date(2026, 7, 29)):
    return doc(session, "nystrs", name, doc_type="minutes", meeting=meeting,
               text=text, pages=pages)


def test_quote_check_ignores_whitespace_and_case():
    text = "The Board   approved the hiring of\nJane Doe as Chief Investment Officer."
    kept, dropped = facts.verify_quotes(
        [{"category": "staffing", "text": "x", "quote": "approved the hiring of jane doe"},
         {"category": "staffing", "text": "y", "quote": "John Roe resigned"},
         {"category": "staffing", "text": "z", "quote": "   "}], text)
    assert [i["text"] for i in kept] == ["x"] and dropped == 2


def test_read_is_cached_per_document(session):
    d = minutes(session)
    first = facts.read_pending(session, None, [d], budget=Decimal("5"))
    second = facts.read_pending(session, EXPLODING_CLIENT, [d], budget=Decimal("5"))
    assert (first["read"], second["read"]) == (1, 0)
    assert session.query(PlanNoteFactRead).count() == 1
    assert facts.pending(session, [d]) == []


def test_short_or_missing_text_costs_nothing(session):
    docs = [minutes(session, "c.pdf", text="Agenda notice"), minutes(session, "d.pdf", text="x " * 40)]
    out = facts.read_pending(session, EXPLODING_CLIENT, docs, budget=Decimal("1"))
    assert out["read"] == 0 and out["skipped_short"] == 2 and out["unread"] == []
    assert facts.pending(session, docs) == []
    assert facts.facts_for(session, docs) == []


def test_budget_stops_before_the_next_document(session):
    docs = [minutes(session, f"{i}.pdf", pages=400) for i in range(3)]
    out = facts.read_pending(session, None, docs, budget=Decimal("0.01"))
    assert out["read"] == 0 and sorted(out["unread"]) == sorted(d.id for d in docs)
    assert len(facts.pending(session, docs)) == 3


def test_budget_counts_what_was_already_spent(session):
    d = minutes(session, pages=10)
    out = facts.read_pending(session, None, [d], budget=Decimal("1"), spent=Decimal("1"))
    assert out["unread"] == [d.id]


def test_annual_reports_and_monthly_reports_are_not_read(session):
    plans(session)
    cafr = doc(session, "nystrs", "acfr.pdf", doc_type="cafr", text=LONG)
    report = doc(session, COMP, POLICE_REPORT, doc_type="performance", text=LONG)
    pack = doc(session, COMP, POLICE_PACK, doc_type="agenda", text=LONG)
    assert facts.pending(session, [cafr, report, pack]) == [pack]


def test_changing_the_prompt_makes_documents_pending_again(session, monkeypatch):
    d = minutes(session)
    facts.read_pending(session, None, [d], budget=Decimal("5"))
    monkeypatch.setattr(facts, "_SYSTEM", facts._SYSTEM + " Changed.")
    assert facts.pending(session, [d]) == [d]


def test_facts_for_carries_document_and_date(session):
    d = minutes(session)
    facts.read_pending(session, None, [d], budget=Decimal("5"))
    items = facts.facts_for(session, [d])
    assert len(items) == 1
    assert items[0]["document_id"] == d.id and items[0]["date"] == date(2026, 7, 29)
    assert items[0]["category"] == "other" and items[0]["quote"] in " ".join(LONG.split())


def test_facts_are_newest_first(session):
    old = minutes(session, "old.pdf", meeting=date(2026, 1, 28))
    new = minutes(session, "new.pdf", meeting=date(2026, 10, 28))
    facts.read_pending(session, None, [old, new], budget=Decimal("5"))
    assert [i["document_id"] for i in facts.facts_for(session, [old, new])] == [new.id, old.id]


def test_malformed_items_are_discarded():
    raw = json.dumps([
        {"category": "staffing", "text": "Kept.", "quote": "q"},
        {"category": "performance", "text": "Wrong category.", "quote": "q"},
        {"category": "ips", "text": "", "quote": "q"},
        {"category": "ips", "text": "No quote."},
        "junk"])
    assert [i["text"] for i in facts.parse_items(raw)] == ["Kept."]
    assert [i["text"] for i in facts.parse_items("```json\n" + raw + "\n```")] == ["Kept."]


def test_unparseable_answer_is_an_error_not_an_empty_read():
    import pytest
    with pytest.raises(ValueError):
        facts.parse_items("I could not find anything.")


def test_long_text_is_read_in_chunks():
    assert [len(c) for c in facts.chunks("x" * 350_000)] == [150_000, 150_000, 50_000]


def test_estimate_scales_with_pages(session):
    small, big = minutes(session, "s.pdf", pages=10), minutes(session, "b.pdf", pages=400)
    assert facts.estimate([big]) > facts.estimate([small]) > 0
    assert facts.estimate([]) == 0


# --- found on the first real run, 2026-12-09 ---------------------------------

class _Msg:
    stop_reason = "end_turn"

    def __init__(self, text):
        self.content = [type("B", (), {"type": "text", "text": text})()]
        self.usage = type("U", (), {"input_tokens": 10, "output_tokens": 10,
                                    "cache_creation_input_tokens": 0,
                                    "cache_read_input_tokens": 0})()


def _client(*answers):
    calls = []

    class C:
        class messages:
            @staticmethod
            def create(**kw):
                calls.append(kw)
                return _Msg(answers[len(calls) - 1])
    return C, calls


GOOD = '[{"category": "staffing", "text": "Jane Doe was hired.", "quote": "hiring of Jane Doe"}]'


def test_a_garbled_answer_is_asked_for_once_more(monkeypatch):
    """One malformed answer out of 107 calls held back a whole plan's note."""
    monkeypatch.setenv("LLM_MODE", "live")
    client, calls = _client('[{"category": "staffing", "text": "x" "quote"', GOOD)
    items, cost = facts.read_text(client, LONG)
    assert [i["text"] for i in items] == ["Jane Doe was hired."] and len(calls) == 2
    assert cost > 0


def test_two_garbled_answers_is_still_an_error(monkeypatch):
    import pytest
    monkeypatch.setenv("LLM_MODE", "live")
    client, calls = _client("nonsense", "more nonsense")
    with pytest.raises(ValueError):
        facts.read_text(client, LONG)
    assert len(calls) == 2


# --- final review, 2026-12-10 ------------------------------------------------

def test_a_document_not_yet_extracted_is_not_cached_as_empty(session):
    """With OCR off a scanned pack has no text yet. Cached as "nothing found",
    it would never be read once its text arrived."""
    d = minutes(session, "scan.pdf", text=None)               # extraction_status "pending"
    out = facts.read_pending(session, EXPLODING_CLIENT, [d], budget=Decimal("1"))
    assert out["not_extracted"] == [d.id] and out["skipped_short"] == 0 and out["unread"] == []
    assert facts.pending(session, [d]) == [d]


def test_the_cost_of_a_failed_read_is_still_counted(session, monkeypatch):
    monkeypatch.setenv("LLM_MODE", "live")
    client, calls = _client("nonsense", "more nonsense")
    d = minutes(session)
    out = facts.read_pending(session, client, [d], budget=Decimal("1"))
    assert out["unread"] == [d.id] and len(out["errors"]) == 1
    assert out["spent"] > 0


def test_estimate_uses_the_text_length_when_it_is_known():
    class D:
        page_count = None
    small, big = facts.estimate([D()]), facts.estimate([D()], chars=2_000_000)
    assert big > small * 10
    assert facts.estimate([D()], chars=4_000) < small


def test_budget_check_uses_the_real_length_of_a_document_with_no_page_count(session):
    d = minutes(session, text="The Board met. " * 100_000, pages=None)      # 1.5m characters
    out = facts.read_pending(session, EXPLODING_CLIENT, [d], budget=Decimal("0.05"))
    assert out["unread"] == [d.id]
