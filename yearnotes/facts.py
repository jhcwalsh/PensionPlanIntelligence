"""The paid re-read: IPS, staffing and other developments, per document.

The summaries were written to describe a meeting, not to record who was
hired or which policy range moved, so two of a year note's five sections
cannot be written from them. This reads each board document once with Haiku
and keeps what it finds in ``plan_note_fact_reads``.

**The cache key includes the model and the prompt.** Editing ``_SYSTEM``, even
to fix a typo, makes every document pending again and the next approved run
pays to re-read them all. Score a prompt change on real documents first.

Every item carries a short verbatim quote, and the quote is checked against
the document's text in code. An item whose quote is not there is dropped and
counted: a fact nobody can find in the source is not one the note may state.
"""
from __future__ import annotations

import hashlib
import json
import os
from decimal import Decimal


import costs
from database import Document, PlanNoteFactRead
from summarizer import MODEL_HAIKU, message_text

from . import sources

MODEL = MODEL_HAIKU
CHUNK_CHARS = 150_000
MIN_CHARS = 500
CATEGORIES = ("ips", "staffing", "other")
QUOTE_CHARS = 200
OPERATION = "plan_notes:facts"

_TOKENS_PER_PAGE = 800
_DEFAULT_PAGES = 20
_CHARS_PER_TOKEN = 3.5
_OUTPUT_TOKENS = 600
_MILLION = Decimal(1_000_000)

_SYSTEM = """\
You read public pension fund board documents for an investment analyst.

From the text you are given, list only facts of these three kinds:

"ips": a change to the investment policy statement, the target asset
allocation, a policy range or a policy benchmark, whether adopted or formally
proposed.

"staffing": a senior investment or executive hire, departure, retirement,
promotion or appointment, or a change in the board or its officers.

"other": any other development an investment professional following this
fund would want to know: funding and contribution decisions, changes to the
assumed rate of return, legislation, litigation, governance changes, a
consultant, custodian or actuary being hired or replaced, fee or cost
initiatives.

Leave out routine procedure (roll call, approval of minutes, adjournment),
commitments to or redemptions from individual funds and managers, and
performance figures. Those are covered elsewhere.

Answer with a JSON list and nothing else. Each element is an object:
  "category": "ips", "staffing" or "other"
  "text": one plain sentence stating the fact, with the names and figures
          the document gives
  "quote": the words from the document that support it, copied exactly,
           at most 200 characters

If the text holds no such facts, answer [].
"""


def prompt_hash() -> str:
    return hashlib.sha1(f"{MODEL}\n{_SYSTEM}".encode("utf-8")).hexdigest()


def _squash(text: str) -> str:
    return " ".join(text.split()).lower()


def verify_quotes(items: list[dict], text: str) -> tuple[list[dict], int]:
    """Keep the items whose quote is in the text; count the rest."""
    haystack = _squash(text or "")
    kept = [i for i in items
            if _squash(i.get("quote") or "") and _squash(i["quote"]) in haystack]
    return kept, len(items) - len(kept)


def parse_items(raw: str) -> list[dict]:
    """The well-formed items in a model answer.

    Raises ValueError when the answer is not a JSON list at all: that is a
    failed read, and caching it as "nothing found" would hide it for good.
    """
    start, end = raw.find("["), raw.rfind("]")
    if start < 0 or end < start:
        raise ValueError("fact read did not return a JSON list")
    try:
        data = json.loads(raw[start:end + 1])
    except ValueError as exc:
        raise ValueError(f"fact read returned malformed JSON: {exc}") from exc
    if not isinstance(data, list):
        raise ValueError("fact read did not return a JSON list")
    out = []
    for it in data:
        if not isinstance(it, dict) or it.get("category") not in CATEGORIES:
            continue
        text, quote = it.get("text"), it.get("quote")
        if not (isinstance(text, str) and text.strip()
                and isinstance(quote, str) and quote.strip()):
            continue
        out.append({"category": it["category"], "text": text.strip(),
                    "quote": quote.strip()[:QUOTE_CHARS]})
    return out


def chunks(text: str) -> list[str]:
    return [text[i:i + CHUNK_CHARS] for i in range(0, len(text), CHUNK_CHARS)]


def _mock_items(text: str) -> list[dict]:
    return [{"category": "other", "text": "Mock fact.",
             "quote": " ".join(text.split())[:60]}]


class ReadError(ValueError):
    """An answer that could not be parsed, and what asking for it cost."""

    def __init__(self, message: str, cost: Decimal):
        super().__init__(message)
        self.cost = cost


def read_text(client, text: str) -> tuple[list[dict], Decimal]:
    """Items and cost for one document's text. Quotes are not yet checked."""
    if os.environ.get("LLM_MODE") == "mock":
        return _mock_items(text), Decimal(0)
    items: list[dict] = []
    cost = Decimal(0)
    with costs.track(OPERATION):
        for chunk in chunks(text):
            # One garbled answer in 107 calls held back a whole plan's note on
            # the first real run, so each chunk gets a second try.
            for attempt in (1, 2):
                message = client.messages.create(
                    model=MODEL, max_tokens=4096, system=_SYSTEM,
                    messages=[{"role": "user", "content": chunk}])
                cost += costs.cost_usd(MODEL, message.usage)
                try:
                    items += parse_items(message_text(message))
                    break
                except ValueError as exc:
                    if attempt == 2:
                        raise ReadError(str(exc), cost) from exc
    return items, cost


def _cached_ids(session, doc_ids: list[int]) -> set[int]:
    if not doc_ids:
        return set()
    return {i for (i,) in session.query(PlanNoteFactRead.document_id)
            .filter(PlanNoteFactRead.document_id.in_(doc_ids),
                    PlanNoteFactRead.prompt_hash == prompt_hash())}


def pending(session, docs: list) -> list:
    """Board documents with no read under the current prompt."""
    board = [d for d in docs if sources.is_board_material(d)]
    done = _cached_ids(session, [d.id for d in board])
    return [d for d in board if d.id not in done]


def estimate(docs: list, chars: int | None = None) -> Decimal:
    """What reading these would cost, from page counts. Deliberately generous.

    ``chars`` is the text length of the one document given, when it is known.
    A document with no page count is otherwise priced as 20 pages, which a
    2m-character pack would exceed many times over.
    """
    price = costs.PRICES[MODEL]
    total = Decimal(0)
    for d in docs:
        by_text = int(chars / _CHARS_PER_TOKEN) if chars is not None else None
        if d.page_count:
            tokens_in = max(d.page_count * _TOKENS_PER_PAGE, by_text or 0)
        else:
            tokens_in = by_text if by_text is not None else _DEFAULT_PAGES * _TOKENS_PER_PAGE
        total += (tokens_in * price.input + _OUTPUT_TOKENS * price.output) / _MILLION
    return total


def read_pending(session, client, docs: list, budget: Decimal,
                 spent: Decimal = Decimal(0)) -> dict:
    """Read what is pending, stopping before the budget would be passed.

    ``unread`` lists the documents left without a read, for any reason: the
    budget, or an answer that could not be parsed. The caller must not write
    a note for a plan with unread documents.
    """
    out = {"read": 0, "skipped_short": 0, "dropped_quotes": 0, "not_extracted": [],
           "spent": Decimal(0), "unread": [], "errors": []}
    todo = pending(session, docs)
    stopped = False
    for d in todo:
        if stopped:
            out["unread"].append(d.id)
            continue
        # One document's text at a time: these are the largest rows we hold.
        text = (session.query(Document.extracted_text)
                .filter(Document.id == d.id).scalar()) or ""
        if len(text.strip()) < MIN_CHARS:
            if d.extraction_status != "done":
                # No text *yet* (a scan waiting for OCR). Not cached, so it is
                # looked at again next run, and not a reason to hold the note.
                out["not_extracted"].append(d.id)
                continue
            _store(session, d.id, [], 0, Decimal(0))
            out["skipped_short"] += 1
            continue
        if spent + out["spent"] + estimate([d], chars=len(text)) > budget:
            stopped = True
            out["unread"].append(d.id)
            continue
        try:
            items, cost = read_text(client, text)
        except ValueError as exc:
            out["spent"] += getattr(exc, "cost", Decimal(0))     # paid for, though unusable
            out["errors"].append(f"document {d.id}: {exc}")
            out["unread"].append(d.id)
            continue
        kept, dropped = verify_quotes(items, text)
        _store(session, d.id, kept, dropped, cost)
        out["read"] += 1
        out["dropped_quotes"] += dropped
        out["spent"] += cost
    return out


def _store(session, doc_id: int, items: list[dict], dropped: int, cost: Decimal) -> None:
    session.add(PlanNoteFactRead(
        document_id=doc_id, prompt_hash=prompt_hash(),
        items_json=json.dumps(items), dropped_quotes=dropped,
        model=MODEL, cost_usd=cost))
    session.commit()


def facts_for(session, docs: list) -> list[dict]:
    """Cached items for these documents, newest document first."""
    by_id = {d.id: d for d in docs}
    if not by_id:
        return []
    rows = (session.query(PlanNoteFactRead)
            .filter(PlanNoteFactRead.document_id.in_(list(by_id)),
                    PlanNoteFactRead.prompt_hash == prompt_hash()))
    out = []
    for row in rows:
        when = sources.doc_date(by_id[row.document_id])
        for it in json.loads(row.items_json or "[]"):
            out.append({**it, "document_id": row.document_id, "date": when})
    out.sort(key=lambda i: (i["date"], i["document_id"]), reverse=True)
    return out
