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
from types import SimpleNamespace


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


# A plan whose minutes cover at least this many months is read from its minutes
# alone. Minutes record what a board decided; its agendas and packs are mostly
# what was put to it, and they are nine tenths of the pages.
MINUTES_MONTHS = 3


def reading_list(docs: list) -> list:
    """The board documents of ONE plan that are worth a paid read.

    Two cuts, both made before any money is spent. A byte-identical copy of a
    document already on the list is left out (a quarter of the corpus on
    2026-12-12). And where the plan's minutes cover ``MINUTES_MONTHS`` months
    or more, only the minutes are read; a plan without them is read in full.
    Reading everything cost about $190 across the corpus, this about $65.
    """
    board = [d for d in docs if sources.is_board_material(d)]
    first = {}
    for d in sorted(board, key=lambda d: d.id):
        first.setdefault(d.content_sha256 or ("doc", d.id), d.id)
    unique = [d for d in board if first[d.content_sha256 or ("doc", d.id)] == d.id]
    minutes = [d for d in unique if d.doc_type == "minutes"]
    months = {(when.year, when.month) for when in map(sources.doc_date, minutes) if when}
    return minutes if len(months) >= MINUTES_MONTHS else unique


def pending(session, docs: list) -> list:
    """One plan's documents on the reading list with no read under the current prompt.

    A document counts as read when a byte-identical copy of it has been.
    """
    board = [d for d in docs if sources.is_board_material(d)]
    done = _cached_ids(session, [d.id for d in board])
    done_hashes = {d.content_sha256 for d in board if d.id in done and d.content_sha256}
    return [d for d in reading_list(board)
            if d.id not in done and d.content_sha256 not in done_hashes]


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


# ---- the same reads as Message Batches: half the price, nothing waits on them

BATCH_CHARS = 30_000_000        # per batch; the API's ceiling is 256 MB
BATCH_REQUESTS = 5_000


def _custom_id(doc_id: int, part: int, parts: int) -> str:
    return f"{doc_id}-{part}-{parts}"


def _text_of(session, doc_id: int) -> str:
    # One document's text at a time: these are the largest rows we hold.
    return (session.query(Document.extracted_text)
            .filter(Document.id == doc_id).scalar()) or ""


def _load_state(path) -> list[str]:
    try:
        return list(json.loads(path.read_text(encoding="utf-8")))
    except (OSError, ValueError):
        return []


def _save_state(path, batch_ids: list[str]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(batch_ids), encoding="utf-8")


def submit_batches(session, client, todo: list, budget: Decimal,
                   spent: Decimal = Decimal(0), log=print) -> dict:
    """Send ``todo`` as Message Batches. Returns the batch ids and what was left out.

    ``todo`` is what ``pending`` returned, for one plan or many. A document is
    left out, and listed as unread, once the half-price estimate of what has
    been queued would pass the budget.
    """
    out = {"batch_ids": [], "queued": 0, "skipped_short": 0, "not_extracted": [],
           "unread": [], "estimate": Decimal(0)}
    requests, size = [], 0

    def flush():
        nonlocal requests, size
        if requests:
            session.commit()            # no transaction held across the network call
            batch = client.messages.batches.create(requests=requests)
            log(f"  Batch {batch.id} submitted: {len(requests)} requests")
            out["batch_ids"].append(batch.id)
        requests, size = [], 0

    # Read off the ORM objects once: every commit below expires them all, and
    # touching one afterwards is a round trip to the database per document.
    plain = [(d.id, d.extraction_status, SimpleNamespace(page_count=d.page_count))
             for d in todo]
    for doc_id, status, d in plain:
        text = _text_of(session, doc_id)
        if len(text.strip()) < MIN_CHARS:
            if status != "done":
                out["not_extracted"].append(doc_id)
            else:
                _store(session, doc_id, [], 0, Decimal(0))
                out["skipped_short"] += 1
            continue
        cost = estimate([d], chars=len(text)) / 2
        if spent + out["estimate"] + cost > budget:
            out["unread"].append(doc_id)
            continue
        parts = chunks(text)
        if requests and (size + len(text) > BATCH_CHARS
                         or len(requests) + len(parts) > BATCH_REQUESTS):
            flush()
        for n, part in enumerate(parts):
            requests.append({"custom_id": _custom_id(doc_id, n, len(parts)),
                             "params": {"model": MODEL, "max_tokens": 4096, "system": _SYSTEM,
                                        "messages": [{"role": "user", "content": part}]}})
        size += len(text)
        out["queued"] += 1
        out["estimate"] += cost
    flush()
    return out


def collect_batches(session, client, batch_ids: list[str], log=print,
                    poll_seconds: float | None = None) -> dict:
    """Wait for these batches and store every document whose answers all parsed.

    A document with a failed or unparseable part is stored nowhere, so it is
    still pending and the caller's ordinary read picks it up. A document
    already read (a batch collected twice) is left alone.
    """
    import batching
    import database

    out = {"read": 0, "dropped_quotes": 0, "failed": [], "spent": Decimal(0)}
    for batch_id in batch_ids:
        session.commit()
        results = batching.run_message_batch(client, [], batch_id=batch_id, log=log,
                                             poll_seconds=poll_seconds)
        by_doc: dict[int, dict] = {}
        for item in results:
            doc_id, part, parts = (int(x) for x in item.custom_id.split("-"))
            entry = by_doc.setdefault(doc_id, {"parts": parts, "items": {}, "cost": Decimal(0),
                                               "ok": True})
            if item.result.type != "succeeded":
                entry["ok"] = False
                continue
            message = item.result.message
            entry["cost"] += costs.cost_usd(MODEL, message.usage, batch=True)
            with costs.track(OPERATION):
                database.record_api_usage(MODEL, message.usage, batch=True)
            try:
                entry["items"][part] = parse_items(message_text(message))
            except ValueError:
                entry["ok"] = False
        for doc_id, entry in by_doc.items():
            out["spent"] += entry["cost"]            # paid for, whether or not it is usable
            if not entry["ok"] or len(entry["items"]) != entry["parts"]:
                out["failed"].append(doc_id)
                continue
            if _cached_ids(session, [doc_id]):
                continue
            items = [it for part in sorted(entry["items"]) for it in entry["items"][part]]
            kept, dropped = verify_quotes(items, _text_of(session, doc_id))
            _store(session, doc_id, kept, dropped, entry["cost"])
            out["read"] += 1
            out["dropped_quotes"] += dropped
    return out


def read_each(session, client, docs: list, budget: Decimal,
              spent: Decimal = Decimal(0)) -> dict:
    """Read documents already chosen, one call each, at the full rate.

    ``read_pending`` draws up one plan's reading list from what it is given,
    so a list that mixes plans has to go through it a document at a time.
    """
    out = {"read": 0, "skipped_short": 0, "dropped_quotes": 0, "not_extracted": [],
           "spent": Decimal(0), "unread": [], "errors": []}
    for d in docs:
        got = read_pending(session, client, [d], budget, spent + out["spent"])
        for key, value in got.items():
            out[key] += value
    return out


def read_pending_batch(session, client, todo: list, budget: Decimal,
                       spent: Decimal = Decimal(0), state_path=None, log=print,
                       poll_seconds: float | None = None) -> dict:
    """Read ``todo`` through the batch API, resuming batches an earlier run left.

    The ids of submitted batches are written to ``state_path`` before the wait
    and removed once their results are stored, so a run that dies while
    waiting has paid for nothing it cannot collect: the next run collects
    those batches first and submits only what is still pending.
    """
    if os.environ.get("LLM_MODE") == "mock":
        return {**read_each(session, None, todo, budget, spent), "failed": []}
    out = {"read": 0, "dropped_quotes": 0, "failed": [], "spent": Decimal(0),
           "skipped_short": 0, "not_extracted": [], "unread": []}

    def merge(got: dict) -> None:
        for key in ("read", "dropped_quotes", "spent"):
            out[key] += got[key]
        out["failed"] += got["failed"]

    left = _load_state(state_path) if state_path else []
    if left:
        log(f"  Collecting {len(left)} batch(es) left by an earlier run")
        merge(collect_batches(session, client, left, log, poll_seconds))
        _save_state(state_path, [])
        done = _cached_ids(session, [d.id for d in todo])
        todo = [d for d in todo if d.id not in done]

    sent = submit_batches(session, client, todo, budget, spent + out["spent"], log)
    for key in ("skipped_short", "not_extracted", "unread"):
        out[key] = sent[key]
    if state_path:
        _save_state(state_path, sent["batch_ids"])
    merge(collect_batches(session, client, sent["batch_ids"], log, poll_seconds))
    if state_path:
        _save_state(state_path, [])
    return out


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
