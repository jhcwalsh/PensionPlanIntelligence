"""A plan's new private-market and hedge fund commitments."""
import json
from datetime import date

from database import FundCommitment
from tests.yearnotes_helpers import FIRE_REPORT, POLICE_REPORT, RUN, START, doc, plans
from yearnotes.commitments import new_commitments, totals

COMP = "nycrs_comptroller"


def commit(session, plan_id, name, asset_class="private_equity", status="approved",
           first_seen="2026-03-01", amount=100.0, evidence_docs=()):
    session.add(FundCommitment(
        plan_id=plan_id, manager_canonical="Mgr", fund_name_raw=name,
        asset_class=asset_class, amount_millions=amount, status=status,
        first_seen=first_seen, last_seen=first_seen,
        evidence=json.dumps([{"document_id": d.id} for d in evidence_docs])))
    session.commit()


def names(session, plan_id):
    return {r["fund"] for r in new_commitments(session, plan_id, START, RUN)}


def test_only_approved_private_market_rows_in_the_window(session):
    plans(session, "nystrs")
    commit(session, "nystrs", "kept")
    commit(session, "nystrs", "hedge", asset_class="hedge_funds_absolute_return")
    commit(session, "nystrs", "proposed", status="proposed")
    commit(session, "nystrs", "public", asset_class="public_equity_us")
    commit(session, "nystrs", "too-old", asset_class="real_estate", first_seen="2025-11-30")
    assert names(session, "nystrs") == {"kept", "hedge"}


def test_rows_carry_what_the_note_needs(session):
    plans(session, "nystrs")
    commit(session, "nystrs", "Fund IX", amount=256.5)
    assert new_commitments(session, "nystrs", START, RUN) == [{
        "manager": "Mgr", "fund": "Fund IX", "asset_class": "private_equity",
        "amount_millions": 256.5, "date": date(2026, 3, 1), "document_ids": []}]


def test_city_fund_takes_comptroller_rows_evidenced_by_its_documents(session):
    plans(session)
    police = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    fire = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    commit(session, COMP, "A", evidence_docs=[police])
    commit(session, COMP, "B", evidence_docs=[fire])
    commit(session, COMP, "C", evidence_docs=[police, fire])
    commit(session, COMP, "D")                      # no evidence: nobody's
    commit(session, "nycppf", "own")
    assert names(session, "nycppf") == {"A", "C", "own"}
    assert names(session, "fdny_pension") == {"B", "C"}
    assert names(session, "nycers") == set()


def test_city_fund_row_lists_only_its_own_evidence_documents(session):
    plans(session)
    police = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    fire = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    commit(session, COMP, "C", evidence_docs=[police, fire])
    assert new_commitments(session, "nycppf", START, RUN)[0]["document_ids"] == [police.id]


def test_undated_row_takes_its_date_from_the_evidence_document(session):
    plans(session)
    police = doc(session, COMP, POLICE_REPORT, doc_type="performance")   # dated 2026-09-30
    commit(session, COMP, "A", first_seen=None, evidence_docs=[police])
    assert new_commitments(session, "nycppf", START, RUN)[0]["date"] == date(2026, 9, 30)


def test_row_with_no_date_at_all_is_left_out(session):
    plans(session, "nystrs")
    commit(session, "nystrs", "undated", first_seen=None)
    session.add(FundCommitment(plan_id="nystrs", fund_name_raw="bad-evidence", status="approved",
                               asset_class="private_equity", evidence="{not json"))
    session.commit()
    assert names(session, "nystrs") == set()


def test_newest_first(session):
    plans(session, "nystrs")
    commit(session, "nystrs", "march", first_seen="2026-03-01")
    commit(session, "nystrs", "july", first_seen="2026-07-29")
    assert [r["fund"] for r in new_commitments(session, "nystrs", START, RUN)] == ["july", "march"]


def test_totals():
    rows = [{"asset_class": "private_equity", "amount_millions": 256.5},
            {"asset_class": "private_equity", "amount_millions": 79.0},
            {"asset_class": "private_equity", "amount_millions": None}]
    assert totals(rows) == {"private_equity": {"count": 3, "sized": 2, "total_millions": 335.5, "unsized": 1}}
    assert totals([]) == {}


# --- found reading the first real notes, 2026-12-09 --------------------------

def shared(session, name, amount, quotes, first_seen="2026-03-01"):
    """A Comptroller row found in several funds' documents; ``quotes`` maps doc -> quote."""
    session.add(FundCommitment(
        plan_id=COMP, manager_canonical="Mgr", fund_name_raw=name, asset_class="private_equity",
        amount_millions=amount, status="approved", first_seen=first_seen, last_seen=first_seen,
        evidence=json.dumps([{"document_id": d.id, "quote": q} for d, q in quotes])))
    session.commit()


def test_a_shared_row_gives_its_amount_only_to_the_fund_whose_document_states_it(session):
    """One Comptroller row carries one amount. The NYCERS and Fire notes both
    showed $256.5m to the same KKR fund; DIF's $234.7m was the Teachers' fund's."""
    plans(session)
    police = doc(session, COMP, POLICE_REPORT, doc_type="performance")
    fire = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    shared(session, "KKR XIV", 256.5, [
        (police, "Committed $256.5 million to KKR North America Fund XIV"),
        (fire, "New private equity commitments including KKR North America Fund XIV")])
    amount = lambda plan: new_commitments(session, plan, START, RUN)[0]["amount_millions"]
    assert amount("nycppf") == 256.5
    assert amount("fdny_pension") is None


def test_a_row_found_only_in_one_funds_documents_keeps_its_amount(session):
    plans(session)
    fire = doc(session, COMP, FIRE_REPORT, doc_type="performance")
    shared(session, "Solo", 40.0, [(fire, "New commitment to Solo Fund")])
    assert new_commitments(session, "fdny_pension", START, RUN)[0]["amount_millions"] == 40.0


def test_a_shared_row_is_dated_by_this_funds_own_documents(session):
    plans(session)
    police = doc(session, COMP, POLICE_REPORT, doc_type="performance")       # dated 2026-09-30
    old_fire = doc(session, COMP, "Monthly-Performance-Review-Material_09-2025-FIRE.pdf",
                   doc_type="performance")                                    # dated 2025-09-30
    shared(session, "Shared", 10.0, [(police, "x"), (old_fire, "y")], first_seen="2025-09-30")
    assert new_commitments(session, "nycppf", START, RUN)[0]["date"] == date(2026, 9, 30)
    assert new_commitments(session, "fdny_pension", START, RUN) == []         # theirs was last year


def test_unsized_rows_are_counted_but_not_summed():
    rows = [{"asset_class": "private_equity", "amount_millions": None},
            {"asset_class": "private_equity", "amount_millions": 40.0}]
    assert totals(rows)["private_equity"] == {"count": 2, "sized": 1, "total_millions": 40.0, "unsized": 1}


def test_a_class_with_no_sized_rows_has_no_total():
    """Zero would read as "$0 committed"; there is simply no figure."""
    rows = [{"asset_class": "real_estate", "amount_millions": None}]
    assert totals(rows)["real_estate"] == {"count": 1, "sized": 0, "total_millions": None, "unsized": 1}


def test_totals_say_how_many_rows_were_sized():
    """NYSTRS's note said "$784 million across the six with a disclosed size"; it was five."""
    rows = [{"asset_class": "private_equity", "amount_millions": a} for a in (200.0, 84.0, None)]
    assert totals(rows)["private_equity"] == {"count": 3, "sized": 2, "total_millions": 284.0, "unsized": 1}
