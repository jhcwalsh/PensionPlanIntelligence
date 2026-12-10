# Plan Year Notes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** One command that writes a checked, sourced, 500-word note per pension plan on its last 12 months, starting with `nystrs`, `nycers`, `nycppf` and `fdny_pension`.

**Architecture:** A new `yearnotes/` package gathers a per-plan dossier from data already in Neon (performance, fund commitments, annual reports) plus a cached Haiku re-read of board documents for IPS, staffing and other developments. Sonnet writes five section texts from the dossier; code assembles the note, checks every figure and the word count, and saves markdown and PDF to `plan_notes/`. The three NYC funds draw on the Comptroller's documents through a filename-to-fund map.

**Tech Stack:** Python 3.12, SQLAlchemy ORM (Neon Postgres live, SQLite in tests), `anthropic==0.125.0`, reportlab via `insights/render.py`, pytest with `LLM_MODE=mock`.

**Spec:** `docs/superpowers/specs/2026-12-09-plan-year-notes-design.md`

## Global Constraints

- Body is at most 500 words; the Sources list sits below it and is not counted.
- Section order is fixed: Performance, New investments, IPS changes, Staffing changes, Other key developments.
- New investments covers exactly these canonical asset classes: `private_equity`, `private_credit`, `real_estate`, `real_assets_infrastructure`, `hedge_funds_absolute_return`.
- No paid call is reachable without `--approve`; `--budget` is a hard stop.
- A note that fails the number or word check twice is not saved. Never downgrade a failed check to a warning.
- A Comptroller document that matches no fund, or more than one, is unplaced: left out and counted, never guessed.
- A city fund never reads performance from `plan_asset_class_horizon` rows of `nycrs_comptroller`.
- No `ALTER TABLE`. New table = new model class + `init_db()`.
- Any loop reading `Document.extracted_text` uses `.options(undefer(Document.extracted_text))`.
- Haiku 4.5 (`summarizer.MODEL_HAIKU`) reads; Sonnet 5 (`summarizer.MODEL_SONNET`) writes with `thinking={"type": "adaptive"}, output_config={"effort": "medium"}`; response text via `summarizer.message_text`.
- Tests: `LLM_MODE=mock pytest tests/ -q`. Use the autouse isolation in `tests/conftest.py` and its `session` fixture; never build your own engine.
- Commits: a plain sentence saying what changed, then a short body saying why. Stage files by name (never `git add .`). Every commit must also stage `SESSION_NOTES.md` (a hook refuses it otherwise): add or extend today's entry, and copy that entry to `$CLAUDE_NOTES_DIR/PensionPlanIntelligence.md` if the variable is set. End the message with `Co-Authored-By: Claude Fable 5.2 <noreply@anthropic.com>`. Do not push.
- Code lives in `yearnotes/`; output lives in `plan_notes/`. `notes/` is served publicly and must not be written to.

## Review Focus

1. The Comptroller renames a file so no token matches (or two do): the document is unplaced and counted in the run output, and no other fund's figures leak in. Test in Task 1 and Task 3.
2. A monthly performance report with no meeting date and a filename whose month cannot be parsed: it is left out of performance rather than dated today. Test in Task 2.
3. Numbers that are not figures (a day in a date, "FY2026", a fund called "Fund 12") must not fail the number check, and negative returns written as `-3.8%`, `−3.8%` or `(3.8)%` must match `-3.8`. Test in Task 7.
4. The budget runs out part-way through the fact reads: reads already made are kept, and a plan with documents still unread gets no note rather than a note from partial facts. Test in Task 9.
5. A document whose text is empty, missing or a one-page notice: skipped with no paid call and no crash. Test in Task 5.

## File Structure

| File | Responsibility |
|---|---|
| `data/comptroller_fund_tokens.json` | Plan id to filename tokens |
| `yearnotes/__init__.py` | Empty |
| `yearnotes/city_funds.py` | Which fund a Comptroller filename belongs to; report data month |
| `yearnotes/sources.py` | The window, and the documents a plan's note draws on |
| `yearnotes/performance.py` | Performance rows for a plan |
| `yearnotes/commitments.py` | New commitments for a plan, with totals |
| `yearnotes/facts.py` | Cached Haiku re-read of documents; quote check |
| `yearnotes/dossier.py` | Assemble everything the writer may use |
| `yearnotes/checks.py` | Number check and word check (pure) |
| `yearnotes/compose.py` | Ask Sonnet for section texts, assemble, check, retry once |
| `yearnotes/output.py` | Save markdown and PDF |
| `yearnotes/refresh.py` | Bring inputs up to date through existing entry points |
| `scripts/build_plan_notes.py` | The command, pricing and spend guard |
| `database.py` | New `PlanNoteFactRead` model |
| `scripts/read_sections.py` | New `--plan` filter |

---

### Task 1: City-fund mapping

**Files:**
- Create: `data/comptroller_fund_tokens.json`, `yearnotes/__init__.py`, `yearnotes/city_funds.py`
- Test: `tests/test_yearnotes_city_funds.py`

**Interfaces:**
- Produces:
  - `COMPTROLLER_ID = "nycrs_comptroller"`
  - `load_tokens() -> dict[str, list[str]]`
  - `is_city_fund(plan_id: str) -> bool`
  - `fund_for_filename(filename: str | None) -> str | None`
  - `report_month(filename: str | None) -> tuple[int, int] | None` — `(year, month)` from a monthly performance report's filename, else `None`
  - `report_data_date(filename: str | None) -> datetime.date | None` — last day of the month two months before `report_month`

The JSON, exactly:

```json
{
  "nycers": ["NYCERS", "Employees-Retirement-System"],
  "nycppf": ["POLICE", "Police-Pension-Fund"],
  "fdny_pension": ["FIRE", "Fire-Pension-Fund"],
  "trsnyc": ["TRS", "Teachers-Retirement-System"],
  "bers_nyc": ["BERS", "Board-of-Education"]
}
```

- [ ] **Step 1: Write the failing tests**

```python
from datetime import date
from yearnotes import city_funds as cf

def test_filenames_map_to_their_fund():
    assert cf.fund_for_filename("Monthly-Performance-Review-Material_07-2026-FIRE.pdf") == "fdny_pension"
    assert cf.fund_for_filename("12.01.2026-NYC-Police-Pension-Fund-Investment-Meeting-Agenda-Package-Public.pdf") == "nycppf"
    assert cf.fund_for_filename("11.18.2026-NYC-Employees-Retirement-System-Investment-Meeting-Public.pdf") == "nycers"
    assert cf.fund_for_filename("11.05.2026-Public-Agenda-Notice-TRS.pdf") == "trsnyc"
    assert cf.fund_for_filename("Monthly-Performance-Review-Material_12-2025-BERS.pdf") == "bers_nyc"

def test_unplaced_when_no_token_or_two():
    assert cf.fund_for_filename("ACFR-2025.pdf") is None
    assert cf.fund_for_filename(None) is None
    assert cf.fund_for_filename("Joint-POLICE-and-FIRE-Meeting.pdf") is None

def test_token_must_be_a_whole_word():
    # "TRS" must not match inside another word
    assert cf.fund_for_filename("2026-NYSTRS-Minutes.pdf") is None
    assert cf.fund_for_filename("Firefly-Capital-Review.pdf") is None

def test_report_data_lags_two_months():
    assert cf.report_month("Monthly-Performance-Review-Material_09-2026-FIRE.pdf") == (2026, 9)
    assert cf.report_data_date("Monthly-Performance-Review-Material_09-2026-FIRE.pdf") == date(2026, 7, 31)
    assert cf.report_data_date("Monthly-Performance-Review-Material_01-2026-NYCERS.pdf") == date(2025, 11, 30)
    assert cf.report_data_date("12.01.2026-NYC-Police-Pension-Fund-Agenda.pdf") is None

def test_city_funds():
    assert cf.is_city_fund("nycppf") and not cf.is_city_fund("nystrs")
    assert not cf.is_city_fund(cf.COMPTROLLER_ID)
```

- [ ] **Step 2: Run, expect failure** — `LLM_MODE=mock pytest tests/test_yearnotes_city_funds.py -q` → ImportError.
- [ ] **Step 3: Implement.** A token matches case-insensitively when not adjacent to a letter or digit on either side (`(?<![A-Za-z0-9])TOKEN(?![A-Za-z0-9])`). Report filenames match `Monthly-Performance-Review-Material_(\d{2})-(\d{4})`.
- [ ] **Step 4: Run, expect pass.**
- [ ] **Step 5: Commit** — "Add the map from Comptroller filenames to NYC funds".

---

### Task 2: Window and source documents

**Files:**
- Create: `yearnotes/sources.py`
- Test: `tests/test_yearnotes_sources.py`

**Interfaces:**
- Consumes: Task 1.
- Produces:
  - `window(run_date: date) -> tuple[date, date]` — `(run_date minus 12 months, run_date)`; 29 Feb falls back to 28 Feb
  - `doc_date(doc) -> date | None` — `meeting_date` if set; else the last day of `report_month` for a monthly performance report; else `downloaded_at`; else `None`
  - `data_as_of(doc) -> date | None` — `report_data_date(filename)` for a monthly report; otherwise `doc_date(doc)`. For a monthly report whose month cannot be parsed and that has no meeting date: `None` (never the download date)
  - `@dataclass SourceSet: plan_id: str; docs: list[Document]; unplaced: list[Document]`
  - `source_documents(session, plan_id: str, start: date, end: date) -> SourceSet` — the plan's own documents plus, for a city fund, Comptroller documents mapped to it, where `start <= doc_date <= end`, newest first. `unplaced` holds in-window Comptroller documents mapped to no fund (empty for a non-city plan). Does not load `extracted_text`.
  - `is_board_material(doc) -> bool` — `doc.doc_type not in database.NON_MEETING_DOC_TYPES` and not a monthly performance report

- [ ] **Step 1: Write the failing tests** (seed `Plan` and `Document` rows through the `session` fixture):

```python
def test_window():
    assert sources.window(date(2026, 12, 9)) == (date(2025, 12, 9), date(2026, 12, 9))
    assert sources.window(date(2028, 2, 29)) == (date(2027, 2, 28), date(2028, 2, 29))

def test_city_fund_gets_its_comptroller_documents_only(session):
    # seed: nycppf own agenda 2026-05-01; comptroller POLICE pack 2026-06-01;
    # comptroller FIRE pack 2026-06-02; comptroller "ACFR-2025.pdf" 2026-04-01
    s = sources.source_documents(session, "nycppf", date(2025, 12, 9), date(2026, 12, 9))
    assert [d.filename for d in s.docs] == [POLICE_PACK, OWN_AGENDA]
    assert [d.filename for d in s.unplaced] == ["ACFR-2025.pdf"]

def test_ordinary_plan_ignores_the_comptroller(session):
    s = sources.source_documents(session, "nystrs", date(2025, 12, 9), date(2026, 12, 9))
    assert all(d.plan_id == "nystrs" for d in s.docs) and s.unplaced == []

def test_documents_outside_the_window_are_left_out(session): ...
    # own doc dated 2025-12-08 excluded; 2025-12-09 included

def test_monthly_report_dates(session):
    # filename ..._09-2026-POLICE.pdf, meeting_date None, downloaded 2026-10-03
    assert sources.doc_date(doc) == date(2026, 9, 30)
    assert sources.data_as_of(doc) == date(2026, 7, 31)

def test_undated_report_has_no_as_of(session):
    # doc_type "performance", filename "Monthly-Performance-Review-Material-POLICE.pdf",
    # meeting_date None, downloaded 2026-10-03
    assert sources.data_as_of(doc) is None

def test_board_material_excludes_annual_reports_and_monthly_reports(session): ...
```

- [ ] **Step 2: Run, expect failure.**
- [ ] **Step 3: Implement.** A document is "a monthly performance report" when `doc_type == "performance"` and its plan is the Comptroller. Datetimes go through `database.as_utc` before `.date()`.
- [ ] **Step 4: Run, expect pass.**
- [ ] **Step 5: Commit** — "Pick the documents a plan's year note draws on".

---

### Task 3: Performance rows

**Files:**
- Create: `yearnotes/performance.py`
- Test: `tests/test_yearnotes_performance.py`

**Interfaces:**
- Consumes: `sources.SourceSet`, `sources.data_as_of`; from `scripts.build_performance_view`: `load_class_map`, `canonical`, `horizon_key`, `_NOT_A_RETURN_PERIOD`, `_as_float`.
- Produces: `performance_rows(session, plan_id: str, source_set: SourceSet, start: date) -> list[dict]`. Each row: `{"asset_class": str, "horizon": str, "return_pct": float, "benchmark_pct": float | None, "gap_pct": float | None, "period_label": str | None, "as_of": date, "document_id": int | None}`. `gap_pct` is `round(return_pct - benchmark_pct, 2)` when both exist. Sorted: `total` first, then asset class name, then horizon.

Rules:
- **City fund:** parse `summaries.performance_data` and `document_section_read.returns_json` for the documents in `source_set.docs` only. `as_of` is `data_as_of(doc)`; a document with no `as_of` contributes nothing.
- **Any other plan:** `PlanAssetClassHorizon` rows for the plan with `as_of_date >= start`; no benchmark.
- Drop rows whose `horizon_key` is `None`.
- One row per `(asset_class, horizon)`: the latest `as_of`; on a tie, a section read beats a summary.

- [ ] **Step 1: Write the failing tests**

```python
def test_city_fund_reads_its_own_reports_not_the_shared_table(session):
    # seed: POLICE report 09-2026 summary performance_data
    #   [{"period":"1 Month (July 2026)","asset_class":"Total Fund","return_pct":0.18,"benchmark_pct":0.53}]
    # FIRE report 09-2026 with Total Fund 0.15; a PlanAssetClassHorizon row for
    # nycrs_comptroller total = 9.99
    rows = performance_rows(session, "nycppf", sset, date(2025, 12, 9))
    total = [r for r in rows if r["asset_class"] == "total"]
    assert [r["return_pct"] for r in total] == [0.18]
    assert total[0]["benchmark_pct"] == 0.53 and total[0]["gap_pct"] == -0.35
    assert total[0]["as_of"] == date(2026, 7, 31)

def test_latest_reading_wins_per_cell(session): ...      # 07-2026 and 09-2026 POLICE reports -> July figure
def test_section_read_beats_summary_on_a_tie(session): ...
def test_ordinary_plan_uses_the_horizon_table(session): ...  # nystrs rows, as_of_date before start dropped
def test_report_without_a_data_date_contributes_nothing(session): ...
def test_total_sorts_first(session): ...
```

- [ ] **Step 2: Run, expect failure.**
- [ ] **Step 3: Implement.** Write a local payload parser (the existing `_rows_from_payload` drops `benchmark_pct`).
- [ ] **Step 4: Run, expect pass.**
- [ ] **Step 5: Commit** — "Collect a plan's performance for its year note".

---

### Task 4: New commitments

**Files:**
- Create: `yearnotes/commitments.py`
- Test: `tests/test_yearnotes_commitments.py`

**Interfaces:**
- Consumes: Task 1; `database.FundCommitment`, `database.Document`.
- Produces:
  - `PRIVATE_CLASSES = ("private_equity", "private_credit", "real_estate", "real_assets_infrastructure", "hedge_funds_absolute_return")`
  - `CLASS_LABELS: dict[str, str]` — `"Private equity"`, `"Private credit"`, `"Real estate"`, `"Real assets"`, `"Hedge funds"`
  - `new_commitments(session, plan_id: str, start: date, end: date) -> list[dict]` — rows `{"manager": str | None, "fund": str | None, "asset_class": str, "amount_millions": float | None, "date": date, "document_ids": list[int]}`, newest first
  - `totals(rows: list[dict]) -> dict[str, dict]` — per asset class `{"count": int, "total_millions": float, "unsized": int}`; `total_millions` sums known amounts rounded to 1 decimal, `unsized` counts rows with no amount

Rules:
- Only `status == "approved"` and `asset_class in PRIVATE_CLASSES`.
- `date` is `first_seen`; when that is null, the earliest `doc_date` of the evidence documents; a row with neither is left out.
- Keep rows with `start <= date <= end`.
- **City fund:** take `nycrs_comptroller` rows and keep one only if at least one evidence `document_id` belongs to a document whose filename maps to this fund. A row whose evidence spans two funds appears for both.

- [ ] **Step 1: Write the failing tests**

```python
def test_only_approved_private_market_rows_in_the_window(session): ...
    # nystrs: approved PE 2026-03-01 kept; proposed PE dropped; approved
    # public_equity_us dropped; approved RE first_seen 2025-11-30 dropped

def test_city_fund_takes_comptroller_rows_evidenced_by_its_documents(session):
    # comptroller row A evidence -> POLICE report; row B -> FIRE report;
    # row C -> both
    assert funds_for("nycppf") == {"A", "C"}
    assert funds_for("fdny_pension") == {"B", "C"}

def test_undated_row_takes_its_date_from_the_evidence_document(session): ...
def test_row_with_no_date_at_all_is_left_out(session): ...

def test_totals():
    rows = [{"asset_class": "private_equity", "amount_millions": 256.5},
            {"asset_class": "private_equity", "amount_millions": 79.0},
            {"asset_class": "private_equity", "amount_millions": None}]
    assert totals(rows) == {"private_equity": {"count": 3, "total_millions": 335.5, "unsized": 1}}
```

- [ ] **Step 2: Run, expect failure.**
- [ ] **Step 3: Implement.** `evidence` is a JSON list of `{document_id, ...}`; tolerate null or malformed JSON as no evidence.
- [ ] **Step 4: Run, expect pass.**
- [ ] **Step 5: Commit** — "Collect a plan's new private-market commitments".

---

### Task 5: Fact reads

**Files:**
- Modify: `database.py` (add the model after `FundActionExtract`)
- Create: `yearnotes/facts.py`
- Test: `tests/test_yearnotes_facts.py`

**Interfaces:**
- Produces, in `database.py`:

```python
class PlanNoteFactRead(Base):
    """Cache of one document's year-note facts (IPS, staffing, other).
    Keyed by document and by a hash of the model and prompt, so a document is
    paid for once per prompt version. See yearnotes/facts.py."""
    __tablename__ = "plan_note_fact_reads"
    id = Column(Integer, primary_key=True, autoincrement=True)
    document_id = Column(Integer, ForeignKey("documents.id"), nullable=False, index=True)
    prompt_hash = Column(String(40), nullable=False)
    items_json = Column(Text, nullable=False)     # JSON list of {category, text, quote}
    dropped_quotes = Column(Integer, default=0)
    model = Column(String(64))
    cost_usd = Column(Numeric(10, 6))
    created_at = Column(DateTime(timezone=True), default=_utcnow, nullable=False)
    __table_args__ = (UniqueConstraint("document_id", "prompt_hash", name="uq_plan_note_fact_read"),)
```

- Produces, in `yearnotes/facts.py`:
  - `MODEL = summarizer.MODEL_HAIKU`, `CHUNK_CHARS = 150_000`, `MIN_CHARS = 500`, `CATEGORIES = ("ips", "staffing", "other")`
  - `prompt_hash() -> str` — sha1 of `MODEL` plus the system prompt
  - `pending(session, docs: list[Document]) -> list[Document]` — board-material documents (Task 2 `is_board_material`) with no cache row for the current `prompt_hash()`
  - `estimate(docs: list[Document]) -> Decimal` — per document `(page_count or 20) * 800` input tokens plus 600 output tokens, priced from `costs.PRICES[MODEL]`
  - `verify_quotes(items: list[dict], text: str) -> tuple[list[dict], int]` — keeps items whose `quote`, whitespace-collapsed and lower-cased, occurs in the same treatment of `text`; returns kept items and the number dropped
  - `read_text(client, text: str) -> tuple[list[dict], Decimal]` — items and cost for one document's text; chunks at `CHUNK_CHARS`
  - `read_pending(session, client, docs: list[Document], budget: Decimal, spent: Decimal = Decimal(0)) -> dict` — returns `{"read": int, "skipped_short": int, "dropped_quotes": int, "spent": Decimal, "unread": list[int]}`; commits after each document
  - `facts_for(session, docs: list[Document]) -> list[dict]` — cached items for these documents, each `{"category", "text", "quote", "document_id", "date"}`, newest first

Rules:
- Item shape from the model: `{"category": one of CATEGORIES, "text": one sentence stating the fact, "quote": verbatim span of at most 200 characters}`. Anything else is discarded.
- "ips" means a change to the investment policy statement, target asset allocation, benchmarks or policy ranges. "staffing" means a senior investment or executive hire, departure, promotion, or a board/trustee change. "other" means a development an investment professional would want that is neither: funding or contribution decisions, legislation, litigation, governance, consultant or custodian changes, fee initiatives. Routine procedure (roll call, minutes approval) is excluded. Commitments to funds and performance figures are excluded; other parts of the note cover them.
- A document whose text is `None` or shorter than `MIN_CHARS` after stripping is skipped: no call, and a cache row with `items_json="[]"` so it is not re-examined.
- Before each document, stop if `spent + estimate([doc]) > budget`; that document and all after it go in `unread`.
- `LLM_MODE=mock`: no client call; one item `{"category": "other", "text": "Mock fact.", "quote": <first 60 non-blank characters of the text>}`, cost 0.
- The model call is `client.messages.create(model=MODEL, max_tokens=4096, system=..., messages=[...])` inside `costs.track("plan_notes:facts")`; cost from `costs.cost_usd(MODEL, message.usage)`.

- [ ] **Step 1: Write the failing tests**

```python
def test_quote_check_ignores_whitespace_and_case():
    text = "The Board   approved the hiring of\nJane Doe as Chief Investment Officer."
    kept, dropped = facts.verify_quotes(
        [{"category": "staffing", "text": "x", "quote": "approved the hiring of jane doe"},
         {"category": "staffing", "text": "y", "quote": "John Roe resigned"}], text)
    assert [i["text"] for i in kept] == ["x"] and dropped == 1

def test_read_is_cached_per_document(session): ...
    # mock mode: read_pending twice -> second call reads 0; one row in the table

def test_short_or_missing_text_costs_nothing(session):
    # docs with extracted_text None, "", "Agenda notice"
    out = facts.read_pending(session, client=EXPLODING_CLIENT, docs=docs, budget=Decimal("1"))
    assert out["read"] == 0 and out["skipped_short"] == 3
    assert facts.pending(session, docs) == []

def test_budget_stops_before_the_next_document(session):
    # three 400-page docs; budget below one estimate
    out = facts.read_pending(session, None, docs, budget=Decimal("0.01"))
    assert out["read"] == 0 and len(out["unread"]) == 3

def test_annual_reports_and_monthly_reports_are_not_read(session): ...
def test_changing_the_prompt_makes_documents_pending_again(session, monkeypatch): ...
def test_facts_for_carries_document_and_date(session): ...
def test_unknown_category_is_discarded(): ...
```

`EXPLODING_CLIENT` is an object whose `messages.create` raises `AssertionError`.

- [ ] **Step 2: Run, expect failure.**
- [ ] **Step 3: Implement.** Load text with `undefer(Document.extracted_text)` one document at a time.
- [ ] **Step 4: Run, expect pass**, then `LLM_MODE=mock pytest tests/ -q -k "deployment or database or yearnotes"`.
- [ ] **Step 5: Commit** — "Add the cached re-read that finds IPS, staffing and other facts".

---

### Task 6: Dossier

**Files:**
- Create: `yearnotes/dossier.py`
- Test: `tests/test_yearnotes_dossier.py`

**Interfaces:**
- Consumes: Tasks 2-5.
- Produces: `build_dossier(session, plan_id: str, run_date: date) -> dict`, JSON-serialisable (dates as ISO strings):

```python
{
  "plan": {"id", "name", "abbreviation"},
  "window": {"start", "end", "earliest_source"},   # earliest_source: oldest doc_date held, or None
  "performance": {"as_of": str | None, "rows": [...]},          # Task 3 rows
  "investments": {"as_of": str | None, "rows": [...], "totals": {...}},   # Task 4, keyed by CLASS_LABELS label
  "ips": {"as_of": str | None, "items": [...], "new_versions": [{"date", "filename"}]},
  "staffing": {"as_of": str | None, "items": [...]},
  "other": {"as_of": str | None, "items": [...]},
  "annual_report": {"fiscal_year": int, "facts": {...}} | None,
  "counts": {"documents": int, "board_documents": int, "unplaced": int, "unread": int},
  "sources": [{"document_id", "date", "filename", "url"}],
}
```

Rules:
- Each section's `as_of` is the newest `as_of`/`date` among its rows or items, else `None`.
- `ips.new_versions`: `IpsDocument` rows for the plan with `fetched_at` in the window, but only when the plan holds more than one `IpsDocument` (a first version is not a change).
- `annual_report`: the latest `CafrExtract` for the plan; `facts` carries its fiscal year and whatever total-fund return and net-position fields that model holds (read the model; include only non-null numeric fields). A city fund uses its own plan id here.
- `sources` lists every document that supplied a performance row, a commitment or a fact item, newest first. Documents that supplied nothing are left off.
- `counts.unread` is the number of board documents with no fact-read cache row.

- [ ] **Step 1: Write the failing tests**

```python
def test_dossier_is_json_serialisable(session): json.dumps(build_dossier(session, "nystrs", RUN))
def test_empty_plan_gives_empty_sections_not_an_error(session):
    d = build_dossier(session, "fdny_pension", RUN)
    assert d["performance"] == {"as_of": None, "rows": []}
    assert d["counts"]["documents"] == 0 and d["sources"] == []
def test_section_as_of_is_its_newest_item(session): ...
def test_first_ips_version_is_not_a_change(session): ...
def test_second_ips_version_in_window_is_listed(session): ...
def test_sources_list_only_documents_that_supplied_something(session): ...
def test_unread_counts_documents_without_a_fact_read(session): ...
```

- [ ] **Step 2: Run, expect failure.** - [ ] **Step 3: Implement.** - [ ] **Step 4: Run, expect pass.**
- [ ] **Step 5: Commit** — "Assemble the dossier a year note is written from".

---

### Task 7: Number and word checks

**Files:**
- Create: `yearnotes/checks.py`
- Test: `tests/test_yearnotes_checks.py`

**Interfaces:**
- Produces:
  - `WORD_LIMIT = 500`
  - `word_count(text: str) -> int` — whitespace-separated tokens containing at least one letter or digit; markdown markers alone (`##`, `*`, `-`) do not count
  - `figures(text: str) -> list[Figure]` where `Figure` is a dataclass `(raw: str, value: Decimal, decimals: int, scale: str | None)`; `scale` is `"billion"`, `"million"`, `"thousand"` or `None`
  - `pool(dossier: dict) -> set[Decimal]` — every number in the dossier: numeric values, and every figure found in its strings
  - `unmatched(text: str, dossier: dict) -> list[str]` — the `raw` of each figure in `text` that the pool does not support

What counts as a figure, and what does not:
- Counted: digits with optional thousands commas and decimals; a leading `$`; a trailing `%`, `bp`/`bps`, or scale word (`billion`, `bn`, `million`, `mn`, `m`, `thousand`, `k`); a leading `-`, `−` (U+2212) or enclosing parentheses makes it negative.
- Not counted: a year 1990-2100 standing alone or after `FY`; a day number next to a month name ("29 July 2026", "July 29"); a quarter (`Q3`, `2026Q1`); a horizon ("3-year", "10 year", "1 month"); ordinals ("3rd").

A figure is supported when any pool value `v` satisfies one of:
- `round(v, decimals) == value`;
- the figure has a scale and `round(v / factor, decimals) == value` for `factor` in `{billion: 1000, million: 1, thousand: 0.001}` (the dossier holds amounts in millions), or the same with `v` taken as plain units (`factor` in `{billion: 1e9, million: 1e6, thousand: 1e3}`);
- sign is ignored only for a figure followed within 30 characters by "below", "behind", "under", "lagged", "trailed" or "underperformed" (a gap of -0.35 may be written "0.35 points behind").

Rounding is half-up on `Decimal`, not banker's.

- [ ] **Step 1: Write the failing tests**

```python
D = {"performance": {"rows": [{"return_pct": -3.8, "benchmark_pct": -3.49, "gap_pct": -0.31}]},
     "investments": {"rows": [{"fund": "N12 Co-Investment", "amount_millions": 256.5}],
                     "totals": {"Private equity": {"count": 3, "total_millions": 1210.0}}}}

def test_values_match_however_they_are_written():
    for s in ("-3.8%", "−3.8%", "(3.8)%", "-3.80%", "$256.5 million", "$257 million",
              "$1.21 billion", "$1.2 billion", "3 commitments", "0.31 points behind"):
        assert unmatched(s, D) == [], s

def test_invented_and_derived_figures_fail():
    assert unmatched("returned 4.2%", D) == ["4.2%"]
    assert unmatched("4 commitments", D) == ["4"]
    assert unmatched("a spread of 0.31 points ahead", D) == ["0.31"]   # sign matters without a "behind" word
    assert unmatched("$1.3 billion", D) == ["$1.3 billion"]

def test_dates_years_horizons_and_names_are_not_figures():
    s = "At the 29 July 2026 meeting (FY2026, Q3) the 3-year return on N12 Co-Investment"
    assert unmatched(s, D) == []

def test_word_count_ignores_markdown_markers():
    assert word_count("## Performance\n\n*As of 31 July 2026*\n\n- The fund returned 4%.") == 10

def test_rounding_is_half_up():
    assert unmatched("2.5%", {"x": 2.45}) == []
```

- [ ] **Step 2: Run, expect failure.** - [ ] **Step 3: Implement.** - [ ] **Step 4: Run, expect pass.**
- [ ] **Step 5: Commit** — "Check a year note's figures and length in code".

---

### Task 8: Compose and save

**Files:**
- Create: `yearnotes/compose.py`, `yearnotes/output.py`
- Test: `tests/test_yearnotes_compose.py`

**Interfaces:**
- Consumes: Task 6 dossier, Task 7 checks.
- Produces:
  - `MODEL = summarizer.MODEL_SONNET`, `SECTIONS = ("performance", "investments", "ips", "staffing", "other")`
  - `HEADINGS = {"performance": "Performance", "investments": "New investments", "ips": "IPS changes", "staffing": "Staffing changes", "other": "Other key developments"}`
  - `empty_line(section: str, dossier: dict) -> str | None` — the fixed sentence for a section with nothing to say, else `None`
  - `write_sections(client, dossier: dict, feedback: str | None = None) -> tuple[dict[str, str], Decimal]` — text per non-empty section, and cost
  - `assemble(dossier: dict, texts: dict[str, str]) -> str` — the body markdown
  - `sources_block(dossier: dict) -> str`
  - `@dataclass Result: markdown: str | None; failures: list[str]; attempts: int; cost: Decimal`
  - `compose(client, dossier: dict) -> Result`
  - in `output.py`: `save(plan_id: str, run_date: date, title: str, markdown: str, out_dir: Path = Path("plan_notes")) -> tuple[Path, Path]` — writes `<plan_id>_<YYYY-MM-DD>.md` and `.pdf` via `insights.render.markdown_to_pdf_bytes(title, date_str, markdown)`; creates the folder

Body layout, exactly:

```
# <Plan name> (<abbreviation>): year in review

*Covers <start> to <end>.[ Earliest source held: <earliest_source>.]*

## Performance

*As of <date>*

<text>

## New investments
...
```

- The bracketed sentence appears only when `earliest_source` is more than 31 days after `start`. Dates are written `9 December 2026`.
- The `*As of ...*` line is omitted for a section using its empty line.
- Empty lines: performance with no rows → "No performance figures held for this period."; investments with no rows → "No new private-market or hedge fund commitments recorded."; for ips/staffing/other with no items → "None recorded in the documents held." when `counts.board_documents > 0`, else "No source material held for this period." For ips, a non-empty `new_versions` counts as content.
- The writer is asked only for the non-empty sections and returns JSON `{section: text}`. It is told: write for an investment professional; plain declarative prose, no bullet lists, no headings; use only facts and figures in the dossier and do no arithmetic; lead performance with the total fund then asset classes; state a figure's date when it differs from the section's; name managers and funds with amounts in new investments; total budget `WORD_LIMIT - word_count(assemble(dossier, {}))` words across sections.
- `compose`: write; assemble; run `unmatched` on the section texts joined (not on code-written lines) and `word_count` on the body. If either fails, call `write_sections` once more with `feedback` naming each unmatched figure and/or the overshoot. If it fails again, `Result.markdown` is `None` and `failures` lists the reasons. On success `markdown` is the body plus `sources_block`.
- `sources_block`: `## Sources` then one `- <date>: [<filename>](<url>)` per source.
- `LLM_MODE=mock`: `write_sections` returns, per non-empty section, "Mock text for <heading>." with cost 0.
- Live call: `client.messages.create(model=MODEL, max_tokens=4096, thinking={"type": "adaptive"}, output_config={"effort": "medium"}, system=..., messages=[...])` inside `costs.track("plan_notes:compose")`.

- [ ] **Step 1: Write the failing tests**

```python
def test_empty_plan_still_gets_a_note(session):
    r = compose(None, EMPTY_DOSSIER)          # counts.board_documents == 0
    assert "No performance figures held for this period." in r.markdown
    assert r.markdown.count("No source material held for this period.") == 3
    assert "*As of" not in r.markdown and r.attempts == 0   # nothing to ask the writer

def test_sections_appear_in_the_fixed_order(): ...
def test_earliest_source_line_only_when_late(): ...

def test_bad_figure_is_retried_once_then_refused(monkeypatch):
    calls = []
    monkeypatch.setattr(compose_mod, "write_sections",
        lambda c, d, feedback=None: (calls.append(feedback) or {"performance": "It returned 99.9%."}, Decimal(0)))
    r = compose(None, DOSSIER)
    assert r.markdown is None and r.attempts == 2
    assert calls[0] is None and "99.9%" in calls[1]
    assert any("99.9%" in f for f in r.failures)

def test_too_long_is_retried_once_then_refused(monkeypatch): ...   # 600-word text
def test_second_attempt_can_succeed(monkeypatch): ...
def test_sources_are_outside_the_word_count(): ...   # 400-word body + 200 source lines passes
def test_save_writes_markdown_and_pdf(tmp_path):
    md, pdf = output.save("nystrs", date(2026, 12, 9), "T", "# T\n\nbody", tmp_path)
    assert md.name == "nystrs_2026-12-09.md" and pdf.read_bytes()[:4] == b"%PDF"
```

- [ ] **Step 2: Run, expect failure.** - [ ] **Step 3: Implement.** - [ ] **Step 4: Run, expect pass.**
- [ ] **Step 5: Commit** — "Write, check and save a plan's year note".

---

### Task 9: The command and its spend guard

**Files:**
- Create: `scripts/build_plan_notes.py`
- Test: `tests/test_build_plan_notes.py`

**Interfaces:**
- Consumes: Tasks 2-8; `scripts.preflight_credit.check`; `summarizer._get_client`.
- Produces: `main(argv: list[str] | None = None) -> int` and `python -m scripts.build_plan_notes <plan_id>... [--approve] [--budget 5.0] [--date YYYY-MM-DD] [--out plan_notes] [--refresh]`. (`--refresh` is wired in Task 10; here it is parsed and ignored.)
- `COMPOSE_ESTIMATE = Decimal("0.15")` per plan.

Behaviour:
1. Unknown plan id → message naming it, exit 2, before anything else.
2. For each plan print: documents in window, board documents, unplaced Comptroller documents, documents awaiting a fact read, and the estimate (`facts.estimate(pending)` + `COMPOSE_ESTIMATE`). Print the total and the budget.
3. Without `--approve`: print "Nothing spent. Re-run with --approve to build the notes." and exit 0. No client is built.
4. With `--approve`: if the total estimate exceeds `--budget`, say so and exit 1 without spending. Otherwise run `preflight_credit.check()` (non-zero → exit with it), `database.init_db()`, then fact reads plan by plan sharing one running `spent`.
5. A plan whose fact reads left any document unread is not composed; the run reports "<plan>: not written, N documents unread (budget)".
6. Otherwise build the dossier, `compose`, and `output.save` on success. A refused note prints its failures.
7. Final lines: one per plan (`written <path>` / `not written: <reason>`), and total spent. Exit 1 if any plan was not written, else 0.
8. In mock mode (`LLM_MODE=mock`) steps 4-7 run with no client and no preflight.

- [ ] **Step 1: Write the failing tests**

```python
def test_without_approve_nothing_is_built(session, monkeypatch, tmp_path, capsys):
    monkeypatch.setattr("summarizer._get_client", lambda: (_ for _ in ()).throw(AssertionError("client built")))
    assert main(["nystrs", "--out", str(tmp_path)]) == 0
    assert "Nothing spent" in capsys.readouterr().out and list(tmp_path.iterdir()) == []

def test_unknown_plan_exits_2(session): assert main(["nosuchplan"]) == 2

def test_approved_mock_run_writes_a_note_per_plan(session, tmp_path):
    assert main(["nystrs", "fdny_pension", "--approve", "--out", str(tmp_path), "--date", "2026-12-09"]) == 0
    assert sorted(p.name for p in tmp_path.iterdir()) == [
        "fdny_pension_2026-12-09.md", "fdny_pension_2026-12-09.pdf",
        "nystrs_2026-12-09.md", "nystrs_2026-12-09.pdf"]

def test_estimate_over_budget_spends_nothing(session, tmp_path): ...     # --budget 0.01 -> exit 1, no files
def test_plan_with_unread_documents_gets_no_note(session, tmp_path, monkeypatch):
    # make facts.read_pending report unread=[doc.id] for nystrs
    assert main(["nystrs", "--approve", "--out", str(tmp_path)]) == 1
    assert list(tmp_path.iterdir()) == []
def test_refused_note_is_not_saved_and_exits_1(session, tmp_path, monkeypatch): ...
```

- [ ] **Step 2: Run, expect failure.** - [ ] **Step 3: Implement.** - [ ] **Step 4: Run, expect pass**, then the whole suite: `LLM_MODE=mock pytest tests/ -q`.
- [ ] **Step 5: Commit** — "Add the build_plan_notes command with a pricing dry run".

---

### Task 10: Refresh

**Files:**
- Create: `yearnotes/refresh.py`
- Modify: `scripts/read_sections.py` (add `--plan`), `scripts/build_plan_notes.py` (wire `--refresh`)
- Test: `tests/test_yearnotes_refresh.py`, and one test added to the existing read-sections test file

**Interfaces:**
- Produces:
  - `scripts/read_sections.py`: `--plan PLAN_ID` (repeatable); when given, `backlog_documents` results are limited to those plans. `backlog_documents(session, reread=False, plan_ids: list[str] | None = None)`.
  - `refresh_ids(plan_ids: list[str]) -> list[str]` — the ids to fetch: the plans asked for, minus any classed `no_materials` in `data/waf_blocked_plans.json`, plus `COMPTROLLER_ID` when any city fund was asked for; order kept, no duplicates
  - `fetch_and_extract(ids: list[str]) -> None` — `pipeline.run_pipeline(plan_ids=ids, do_summarize=False)`, then `refresh_cafrs` for the plans asked for (it fetches only)
  - `waiting(session, ids: list[str]) -> dict` — `{"unsummarised": [doc ids], "unread_reports": [doc ids], "cafrs": [plan ids with an annual report document newer than their latest CafrExtract], "estimate": Decimal}`; estimate = `0.03` per unsummarised document + `read_sections._estimate_cost(len(unread_reports))` + `0.05` per CAFR
  - `run_paid(session, ids: list[str], budget: Decimal) -> Decimal` — in order: `summarizer.run_summarizer(doc_ids=...)`; `python -m scripts.read_sections --approve --budget <b> --plan nycrs_comptroller --per-plan 0` (only when there are unread reports); `extract_cafr_investments.py <plans>` (only for `cafrs`); `python -m scripts.build_performance_view`; `python -m scripts.build_fund_commitments`. Returns the estimate it ran under. Refuses (raises `BudgetExceeded`) before starting if the estimate exceeds the budget. Child commands run with `subprocess.run([sys.executable, ...], check=True)`.

Command behaviour with `--refresh`:
- Always runs `fetch_and_extract` first (free), then prints the `waiting` counts and estimate.
- Without `--approve`: stops there with "Nothing spent" (the note dry run from Task 9 is still printed, with a line saying it will change once the refresh is run).
- With `--approve`: `run_paid` under `--budget`, then the note stages under what remains of the budget.
- If a derived-data build prints "shape changed", repeat that line in the final output with "restart the Render service".

The summariser runs as a batch and cannot be stopped at a ceiling mid-run, which is why refresh is gated on the estimate rather than on running spend. Say so in the module docstring.

- [ ] **Step 1: Write the failing tests**

```python
def test_refresh_ids_adds_the_comptroller_and_drops_plans_with_nothing_to_fetch():
    assert refresh_ids(["nystrs", "nycers", "nycppf", "fdny_pension"]) == [
        "nystrs", "nycers", "nycppf", "nycrs_comptroller"]
    assert refresh_ids(["nystrs"]) == ["nystrs"]

def test_waiting_counts_unsummarised_and_unread_reports(session): ...
def test_run_paid_refuses_over_budget_before_starting(session, monkeypatch):
    monkeypatch.setattr("summarizer.run_summarizer", boom); monkeypatch.setattr("subprocess.run", boom)
    with pytest.raises(BudgetExceeded): run_paid(session, ["nystrs"], Decimal("0.00"))
def test_refresh_without_approve_runs_only_the_free_step(session, monkeypatch, capsys): ...
    # fetch_and_extract called once; run_paid never called; "Nothing spent" printed
def test_read_sections_plan_filter(session): ...   # backlog_documents(plan_ids=["a"]) returns only plan a
```

- [ ] **Step 2: Run, expect failure.** - [ ] **Step 3: Implement.** Read `scripts/waf_blocked_ids.py` first and use its loader rather than parsing the JSON again.
- [ ] **Step 4: Run, expect pass**, then `LLM_MODE=mock pytest tests/ -q`.
- [ ] **Step 5: Commit** — "Refresh a plan's inputs before its year note is built".

---

### Task 11: The Comptroller's missing performance reports

This is an investigation with a fix at the end, not a test-first task. Held today: report files `12-2025`, `01-2026`, `02-2026`, `05-2026`, `06-2026`, `07-2026`, `09-2026` for each of five funds. Missing: `03-2026`, `04-2026`, `08-2026`, and everything after `09-2026`.

**Files:** to be determined by the finding; expect `fetcher.py` and/or `data/known_plans.json`, with a test in the fetcher's existing test file.

- [ ] **Step 1: See what the library lists.** Render `https://comptroller.nyc.gov/bamlibrary/` the way the fetcher does (read `scripts/probe_scrape.py` for the existing way to do this) and list every link containing `Monthly-Performance-Review`. Record which months the library offers.
- [ ] **Step 2: Compare with what we hold** (`documents` rows for `nycrs_comptroller`, `doc_type='performance'`), and sort each missing month into: not published; published and not discovered; discovered and not downloaded (check `document_skips`, `pruned_documents`, and the `max_docs_per_plan=50` cap in `pipeline.run_pipeline`).
- [ ] **Step 3: Fix what is fixable.** If links are being dropped, write a failing fetcher test from the real HTML of the listing (saved as a fixture) and fix discovery. If the 50-document cap is the cause, fetch the Comptroller with a higher cap in `yearnotes/refresh.py` and record why in a comment.
- [ ] **Step 4: Fetch the missing reports** — `python pipeline.py nycrs_comptroller --fetch-only`, then `--extract-only`. Summarising them is paid and waits for Task 12.
- [ ] **Step 5: Record the outcome** in the spec's "What exists today" section: which months are now held, and which the Comptroller has not published.
- [ ] **Step 6: Commit** — "Fetch the Comptroller performance reports that discovery was missing" (or, if nothing was fixable, "Record which Comptroller performance reports are unpublished").

---

### Task 12: First real run, and the docs

**Files:**
- Create: `plan_notes/*.md`, `plan_notes/*.pdf` (four of each)
- Modify: `CLAUDE.md`, `SESSION_NOTES.md`

- [ ] **Step 1: Create the table** — `python -c "import database; database.init_db()"` against Neon.
- [ ] **Step 2: Price it** — `python -m scripts.build_plan_notes nystrs nycers nycppf fdny_pension --refresh`. Report the refresh estimate and the note estimate to James and **wait for his go-ahead before any `--approve`**.
- [ ] **Step 3: Run it** with `--refresh --approve --budget <agreed>`.
- [ ] **Step 4: Read all four notes.** For each: every section present in order; body at most 500 words; spot-check three figures per note against the source document; each Sources link opens. Open each PDF and look at it.
- [ ] **Step 5: Check the cost** — sum `api_usage.cost_usd` for operations starting `plan_notes:` and compare with the estimate.
- [ ] **Step 6: Add a "Plan year notes (`yearnotes/`)" section to `CLAUDE.md`**: the command, the dry run and budget, the prompt-hash cache and what editing the prompt costs, the Comptroller filename map and the "unplaced" rule, the number check, and that `plan_notes/` is not public.
- [ ] **Step 7: Run the suite** — `LLM_MODE=mock pytest tests/ -q`.
- [ ] **Step 8: Commit** — "Add the first four plan year notes and document how they are built".
