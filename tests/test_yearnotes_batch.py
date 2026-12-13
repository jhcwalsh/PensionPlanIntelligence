"""Minutes-first reading lists, and the fact reads as Message Batches."""
import json
from datetime import date
from decimal import Decimal
from types import SimpleNamespace

from database import PlanNoteFactRead
from tests.yearnotes_helpers import doc
from yearnotes import facts

LONG = "The Board approved the hiring of Jane Doe as Chief Investment Officer. " * 20
ANSWER = json.dumps([{"category": "staffing", "text": "Jane Doe was hired as CIO.",
                      "quote": "approved the hiring of Jane Doe"}])


def _minutes(session, n, month, **kw):
    return doc(session, "nystrs", f"min{n}.pdf", doc_type="minutes",
               meeting=date(2026, month, 15), text=LONG, pages=5, **kw)


def _pack(session, n, month=7):
    return doc(session, "nystrs", f"pack{n}.pdf", doc_type="board_pack",
               meeting=date(2026, month, 15), text=LONG, pages=300)


def test_minutes_alone_are_read_when_they_cover_three_months(session):
    mins = [_minutes(session, n, month) for n, month in enumerate((3, 6, 9))]
    pack = _pack(session, 1)
    assert set(facts.reading_list(mins + [pack])) == set(mins)
    assert pack not in facts.pending(session, mins + [pack])


def test_a_plan_with_few_minutes_is_read_in_full(session):
    mins = [_minutes(session, n, month) for n, month in enumerate((3, 3, 6))]   # two months
    pack = _pack(session, 1)
    assert set(facts.reading_list(mins + [pack])) == set(mins + [pack])


def test_an_identical_copy_is_not_read_twice(session):
    a, b = _pack(session, 1), _pack(session, 2)
    a.content_sha256 = b.content_sha256 = "f" * 64
    session.commit()
    assert facts.reading_list([b, a]) == [a]
    facts.read_pending(session, None, [a], budget=Decimal("5"))
    assert facts.pending(session, [a, b]) == []          # b counts as read through a


class FakeBatches:
    """Enough of client.messages.batches for one round trip."""

    def __init__(self, answer=ANSWER, fail=()):
        self.answer, self.fail, self.created = answer, set(fail), []

    def create(self, requests):
        self.created.append(requests)
        return SimpleNamespace(id=f"batch_{len(self.created)}")

    def retrieve(self, batch_id):
        return SimpleNamespace(id=batch_id, processing_status="ended")

    def results(self, batch_id):
        usage = SimpleNamespace(input_tokens=1000, output_tokens=100,
                                cache_creation_input_tokens=0, cache_read_input_tokens=0)
        for request in self.created[int(batch_id.split("_")[1]) - 1]:
            cid = request["custom_id"]
            if int(cid.split("-")[0]) in self.fail:
                yield SimpleNamespace(custom_id=cid, result=SimpleNamespace(type="errored"))
                continue
            message = SimpleNamespace(usage=usage,
                                      content=[SimpleNamespace(type="text", text=self.answer)])
            yield SimpleNamespace(custom_id=cid,
                                  result=SimpleNamespace(type="succeeded", message=message))


def _client(**kw):
    batches = FakeBatches(**kw)
    return SimpleNamespace(messages=SimpleNamespace(batches=batches)), batches


def _live(monkeypatch):
    monkeypatch.delenv("LLM_MODE", raising=False)
    monkeypatch.setattr("database.record_api_usage", lambda *a, **k: None)


def test_batch_read_stores_checked_facts_at_half_price(session, monkeypatch, tmp_path):
    _live(monkeypatch)
    a, b = _pack(session, 1), _pack(session, 2)
    client, batches = _client(fail=[b.id])
    state = tmp_path / "state.json"
    out = facts.read_pending_batch(session, client, [a, b], Decimal("5"),
                                   state_path=state, poll_seconds=0)
    assert out["read"] == 1 and out["failed"] == [b.id]
    assert len(batches.created) == 1 and len(batches.created[0]) == 2
    row = session.query(PlanNoteFactRead).one()
    assert row.document_id == a.id and json.loads(row.items_json)[0]["category"] == "staffing"
    sync_price = Decimal("1000") / 1_000_000 * 1 + Decimal("100") / 1_000_000 * 5
    assert Decimal(row.cost_usd) == sync_price / 2
    assert facts.pending(session, [a, b]) == [b]          # the failure is still pending
    assert json.loads(state.read_text()) == []            # nothing left to collect


def test_batch_read_stops_at_the_budget(session, monkeypatch):
    _live(monkeypatch)
    docs = [_pack(session, n) for n in range(3)]
    client, batches = _client()
    out = facts.read_pending_batch(session, client, docs, Decimal("0.01"), poll_seconds=0)
    assert out["read"] == 0 and sorted(out["unread"]) == sorted(d.id for d in docs)
    assert batches.created == []


def test_a_batch_left_by_a_dead_run_is_collected_not_resubmitted(session, monkeypatch, tmp_path):
    _live(monkeypatch)
    a = _pack(session, 1)
    client, batches = _client()
    sent = facts.submit_batches(session, client, [a], Decimal("5"))
    state = tmp_path / "state.json"
    state.write_text(json.dumps(sent["batch_ids"]))       # the run died here
    out = facts.read_pending_batch(session, client, [a], Decimal("5"),
                                   state_path=state, poll_seconds=0)
    assert out["read"] == 1 and len(batches.created) == 1
    assert session.query(PlanNoteFactRead).count() == 1
