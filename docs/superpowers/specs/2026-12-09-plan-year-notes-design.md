# Plan year notes: design

Date: 2026-12-09. Status: awaiting James's approval.

## Intent

A one-page note per pension plan that tells an investment professional what
has happened at that plan over the past 12 months. The reader knows the
industry and wants facts they can rely on and trace, not a general essay.

The first run covers four plans: NYSTRS (`nystrs`), NYCERS (`nycers`), NYC
Police (`nycppf`) and NYC Fire (`fdny_pension`). The design must extend to any
plan without rework, but only these four have to work on day one.

## What the note contains

At most 500 words of body text, in this order:

1. **Performance.** The plan as a whole first, then asset classes.
2. **New investments.** Private equity, private credit, real estate, real
   assets and hedge funds only.
3. **IPS changes.** If there are none on record, one line saying so.
4. **Staffing changes.** Senior hires, departures, board changes.
5. **Other key developments.**

Under the title, one line states what the note covers: the window, and the
date of the earliest source actually held when that is later than the
window's start (for the city funds, about January 2026).

Each section carries an "as of" date: the date of the newest source it drew
on. For performance that is the period the figures run to, not the date the
report was published. A section with no source material says so in one line rather than being
dropped, so the reader can tell "nothing happened" from "we have nothing".
That holds for a thin plan too: a note is always produced, however many
sections say "no source material". `fdny_pension` has no documents of its
own, so its note rests on the Comptroller's Fire material and its annual
report.

Below the body, outside the 500 words, a **Sources** list: the documents the
note drew on, with date and link. (My call. The reader needs traceability and
the word cap should not be spent on it.)

## Goals

- Every figure in the note is in the source data. Enforced by code, see
  "Number check".
- As current as the public record allows on the day it is run.
- Cheap to re-run: a second run reads only documents it has not read before.
- Nothing is spent on model calls without an explicit flag and a budget.

## Non-goals

- Emailing the notes, or showing them on the public site.
- A schedule. It is run by hand.
- Meeting recordings. We hold no transcripts, and FDNY's catalogue stops in 2019.
- Re-filing the Comptroller's documents under each fund in the database (see
  "The three city funds"). Worth doing later; it changes what the app shows
  and is a separate decision.

## Anti-goals

- A fluent note with a number nobody can source.
- A city fund's note quoting another city fund's return or commitment.
- Stale performance presented without its date.

## What exists today (measured 2026-12-09)

| Plan | Own documents, last 12 months | Notes |
|---|---|---|
| `nystrs` | 8 minutes, 2 board packs, annual report, 1 IPS version, 31 fund commitments | Performance rows to 2026-07-29 |
| `nycers` | 20 board agendas | Administrative board; no investment content |
| `nycppf` | 1 annual report | Board publishes agendas only |
| `fdny_pension` | none in the period | Listed as `no_materials` |

Investment material for the three city funds is filed under a fourth plan,
`nycrs_comptroller` (the Comptroller's Bureau of Asset Management library):
investment meeting packs and monthly performance reports for NYCERS, Police,
Fire, Teachers and BERS. The fund is in each filename ("NYCERS",
"Employees-Retirement-System", "POLICE", "Police-Pension-Fund", "FIRE",
"Fire-Pension-Fund", "TRS", "Teachers", "BERS"). That material starts at
January 2026, so the city funds' window is about 11 months.

Two consequences found while looking:

- `plan_asset_class_horizon` holds one row per (plan, asset class, horizon,
  quarter). For `nycrs_comptroller` that key collapses five funds into one
  cell, so its rows cannot say which fund a return belongs to. **The note must
  not read performance for a city fund from those rows.**
- The 72 `fund_commitments` rows under `nycrs_comptroller` are not attributed
  to a fund either, but each row's `evidence` JSON lists the `document_id`s it
  came from, and the document's filename names the fund.

Monthly performance reports are held for 7 meetings (5 funds x 7 = 35). The
month in the filename is the meeting month and the data lags it by two: the
newest file, `09-2026`, reports July 2026. Files `03-2026`, `04-2026` and
`08-2026` are missing (the last would carry June, the fiscal year end), as is
everything after `09-2026`.

Checked 2026-12-09: all 35 reports have extracted figures in
`summaries.performance_data` (11-38 items each, total fund and asset classes),
and all but the five `09-2026` files also have section reads. So the monthly
reports alone can carry a city fund's performance section; the long meeting
packs are not needed for it. No Comptroller filename names two funds, and the
only one that names none is the aggregate `ACFR-2025.pdf`.

**Outcome of the investigation (2026-12-09).** Nothing was wrong with the
monthly reports: the Comptroller's library lists exactly the seven files we
hold for the period and has published none for `03`, `04`, `08` or after
`09-2026` (it skipped `03-2025` the same way). The latest public performance
for the city funds is therefore July 2026. Its separate quarterly reports
stopped at 1Q23.

What was wrong is that the library is 111 pages of 15 documents, newest
first, and the fetcher read only the first. Four 2026 investment meeting
packs (NYCERS January and April, Police January, Teachers January) and three
agenda notices had rolled off page one unseen. Fixed: the registry now lists
pages two and three for the nightly run, pages two to six were fetched once
to backfill 2026, and the fetcher now reads the `12.03.2026-` date shape so
the 2025 packs on those pages are filtered out rather than pulled in. The
Dec 2025 packs that fall inside a 12-month window stay unfetched under the
project's 2026-onward rule.

Long packs run to 230-470 pages. `LENGTH(extracted_text)` measures gzipped
bytes (100-150 KB), so the text is roughly ten times that.

## Approaches considered

- **A. Write from existing summaries only.** Cents per plan. Rejected: the
  summaries were not written to capture staffing or IPS changes, and those
  are two of the five sections.
- **B. Re-read every source document for all five sections.** Best recall,
  but pays to re-derive performance and commitments that are already
  extracted and checked.
- **C. Mix (chosen by James).** Performance and new investments come from
  data already extracted. IPS changes, staffing and other developments come
  from a focused re-read of the source documents, cached per document.

## Design

Four stages, one command: `python -m scripts.build_plan_notes <plan ids>`.

### 1. Refresh (`--refresh`)

Bring the inputs up to date before anything is written. For the plans asked
for, plus `nycrs_comptroller` when any city fund is among them:

1. Fetch, extract and summarise now: the existing `pipeline.py <ids>` path.
   Naming ids explicitly bypasses the blocked-plans filter. `fdny_pension` is
   skipped (nothing to fetch).
2. Annual reports: `refresh_cafrs.py` then `extract_cafr_investments.py` for
   these plans, to pick up FY2026 reports (June 2026 year end) where published.
3. Section reads for any monthly performance report that has none
   (`scripts.read_sections`, restricted to those documents), since the
   summariser alone sees only the front of each report.
4. Rebuild derived data: `scripts.build_performance_view` and
   `scripts.build_fund_commitments`.

A one-off investigation belongs with this stage and is part of the work:
**find out why the Comptroller's monthly performance reports stop at the
`09-2026` file and why three earlier files are missing**, then fix discovery
or record that the Comptroller has not published them. Without it, city-fund
performance stops at July 2026 and has no June year-end figure.

Refresh reuses existing entry points; it adds no new fetching code beyond
whatever that investigation needs.

Refresh is its own gated step and runs before anything is priced for the
note, because what it fetches decides what there is to read. `--refresh`
without `--approve` fetches and extracts (free) and reports how many
documents are waiting to be summarised or section-read, with an estimate;
with `--approve` it runs them under `--budget`. (My call.)

### 2. The three city funds

A small mapping decides which fund a Comptroller document belongs to, from
its filename. It lives in one place (a function plus a JSON map of plan id to
filename tokens) and returns nothing for a document it cannot place; an
unplaced document is left out and counted in the run's output, never guessed.

For `nycers`, `nycppf` and `fdny_pension` the note's inputs are the plan's own
documents plus the Comptroller documents mapped to it. From that set:

- **Performance** is collected per document (the summaries' `performance_data`
  and `document_section_read` rows for those documents, through the same
  collectors `build_performance_view` uses), never from `nycrs_comptroller`'s
  rows in the horizon table.
- **Commitments** are `nycrs_comptroller` rows whose evidence documents map
  to the fund. A row evidenced by documents of two funds goes to both.

A document whose filename matches more than one fund, should one appear, is
treated as unplaced: it supplies no performance, commitments or facts.

For `nystrs` and any ordinary plan, performance comes from
`plan_asset_class_horizon` and commitments from `fund_commitments` directly.

### 3. Fact reads (the paid re-read)

For each source document in the window that is board material (not an annual
report), one pass with Haiku 4.5 pulls out, as structured items: IPS or
asset-allocation policy changes, staffing and board changes, and other
developments. Each item carries a short verbatim quote and the document id.

- Cached in a new table (one row per document, keyed by document id plus a
  hash of the model and prompt), on the pattern of `fund_action_extracts`.
  A document already read is never paid for again.
- Long documents are read in chunks; the builder picks the chunking.
- Documents under a few hundred characters of text (one-page agenda notices)
  are skipped.
- Loops that read `extracted_text` use `undefer`, as elsewhere.
- Each item's quote is checked in code against the document's text, after
  collapsing whitespace. An item whose quote is not found is dropped and
  counted in the run's output.

IPS changes also draw on `ips_documents`: a second version for a plan inside
the window is itself a change worth stating.

### 4. Compose and check

Code assembles a dossier per plan: performance figures with dates, approved
commitments in the five named asset classes first seen in the window, the
fact-read items, and the latest annual-report facts. Sonnet 5 writes the note
from the dossier alone, to the fixed section order, with adaptive thinking at
medium effort (the briefings' setting).

**Number check.** Every number in the body (percentages, dollar amounts,
counts; years and dates aside) must match a number in the dossier by value,
not by spelling: 8.1% matches 8.10%, $1.2 billion matches 1,200 in a
millions field, and a figure may be rounded to the precision the note shows
it at. Nothing the writer works out for itself passes: a sum, a difference
or a count ("four commitments") is allowed only if the dossier already
carries it. So the dossier supplies the obvious ones ready-made: the number
and total of commitments per asset class, and each return's gap to its
benchmark. **Word check.** The body must be 500 words or fewer. On either failure the note is re-requested once with
the failure named. If the number check fails again, nothing is saved for that
plan and the run reports it.

**Changed after the first real runs (2026-12-09).** The writer overshot its
word target on every attempt, even aimed at 80% of the room with a cap per
section, so "refuse on the second over-length attempt" refused half the notes.
A note that is *only* too long after the retry now has closing sentences cut
by code, longest section first, until it fits; it is then checked again and
the run reports how many sentences were cut. Trimming can remove a figure but
never add one, so the number check is not weakened. A failed check is still
never downgraded to a warning: a note is saved only if it passes both.

### Output

`plan_notes/<plan_id>_<run date>.md` and a PDF beside it, rendered with the
existing `insights/render.py`. A new top-level folder, not `notes/`, because
the app serves `notes/` publicly. Committed to git so James can read the diff
between runs. No `Publication` row, no email.

### Spend guard

On the pattern of `scripts/read_sections.py`: without `--approve` the command
prices the run (documents to read, estimated cost) and makes no paid call;
`--budget` is a hard stop. Expected first-run cost for the four plans is a
few dollars, almost all of it the fact reads of long packs. Usage is recorded
in `api_usage` under its own operation names. The command starts with the
credit preflight.

## Constraints

- No `ALTER TABLE`: the cache table is a new model plus `init_db()`.
- Tests run under `LLM_MODE=mock` with the existing DB-isolation fixtures.
  The fund mapping, the number check and the word check are pure functions
  and are tested without a model.
- The window is the 12 months to the run date, by meeting date, falling back
  to the download date where a document has none.

## Left to the builder

- Module layout (a `plan_notes/` package beside `funds/` is the obvious shape,
  with the output folder named to avoid clashing with it).
- The fact-read prompt and schema, chunk size, and the cache table's columns.
- How the dossier is laid out for the writer, and the PDF styling.
- How to map a filename when the Comptroller changes its naming again.

## My calls, for James to check

- Sources list sits outside the 500 words.
- Output goes to a new `plan_notes/` folder, off the public site.
- Haiku reads, Sonnet writes.
- A note that fails the number or word check twice is not saved.
- The number check matches by value and allows rounding, but no arithmetic
  by the writer.
- Refresh is priced and approved separately from the note itself.
- Comptroller documents stay filed where they are; the mapping is applied
  when the note is built.
