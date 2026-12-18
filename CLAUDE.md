# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

Two layered systems sharing one SQLite database (`db/pension.db`, ~64 MB, tracked in git):

1. **Meeting-document pipeline** (`pipeline.py`, `fetcher.py`, `extractor.py`, `summarizer.py`) — fetches board materials and CAFRs from ~148 U.S. public pension plans, extracts text, summarizes with Claude per-document. Mostly cloud: GHA cron handles 137 of 148 plans daily. The plans in `data/waf_blocked_plans.json` / `data/waf_blocked_cafr_plans.json` are skipped by every cloud run — 8.5% of tracked AUM, though 4 of them had no documents anyway.

   **"Blocked" means three different things**, established by probe on 2026-09-01 and recorded as `blocked_by` on each entry. Rendering a plan's listing page and downloading the PDFs it links to are independent problems, and a plan is only recoverable if both work:
   - `datacentre_ip` (6 materials, 2 CAFR) — a residential IP gets through on both. These the Mac mini fetches nightly; see the cadence table below. `urs_ut` joined on 2026-09-10: a runner's browser gets an empty listing page where a residential one gets 291 links, the current board documents among them extensionless router links the fetcher now recognises.
   - `download_403` (`asrs`, `corp_az`, `acrs_pa`, `strs_ohio`) — the listing page renders fine and every PDF 403s, to plain `requests`, to a cookie-carrying session, and to Playwright's own browser request context alike. Discovery without download is worthless, so no host we have serves these.
   - `other` (`frs`, `pgcers_md`) — the listing page itself 403s from a residential IP. `frs` is the mirror image of the group above: its PDFs download fine, it just cannot be discovered.
   - `no_materials` (`scers_suffolk`, `rsa_al`; `wv_imb`, `gmebs_ga`, `fdny_pension` added 2026-10-27) — **not blocked, and nothing to fetch.** RSA's board pages hold only Vimeo recordings; its transcripts stopped in 2021. The board page renders from anywhere and is a department directory: 92 anchors, all navigation, and "agenda"/"minutes"/"meeting" appear zero times. It stays on the list so the daily pipeline does not spend a Playwright run on a directory page. Neither a new host nor a new selector helps; only Suffolk publishing something does.

   Never derive that split by reading the `reason` strings; `scripts/waf_blocked_ids.py` is the one source of truth, and anything not classified `datacentre_ip` is excluded from the mini's job so an unclassified new entry is skipped rather than failed nightly.
2. **Insights automation** (`insights/` package) — composes monthly / quarterly / annual editorial briefings from the existing summaries (the daily digest was retired on 2026-09-12). All auto-publish and email a copy; nothing waits on approval. The weekly cadence still runs but is **silent** (no email, no notes file) because monthly composes from weekly publications — see the cadence-cascade note below.

The Streamlit app (`app.py`) reads from the same DB and surfaces both layers as tabs.

A third layer, the RFP alerts pipeline (`rfp/`, `lib/`, `api/`), was removed on
2026-08-16 together with the FastAPI service that served it. The `rfp_records`
table and its 189 rows are deliberately retained, frozen: `twin_builder`
and `scripts/build_manager_roster` still read them for the `rfp_state` facet and
for consultant/custodian/actuary relationships. Nothing refreshes them, so the
twins' freshness dates on those facets stop advancing. See
`docs/superpowers/specs/2026-08-16-low-maintenance-app-design.md`.

## Common commands

```bash
# Tests — both layers share the same conftest. Mock both LLM modes.
LLM_MODE=mock pytest tests/ -q
LLM_MODE=mock pytest tests/test_weekly_e2e_mock.py -q          # one insights file
LLM_MODE=mock pytest tests/ -k token                            # by name pattern

# DB schema management — no Alembic; init_db() is idempotent
python -c "import database; database.init_db()"

# Which backend am I on? (DATABASE_URL decides; .env is loaded by database.py)
python -c "import database; print(database.engine.dialect.name)"

# Compare every read in queries.py across two backends (read-only both sides)
python scripts/compare_backends.py db/pension.db "$DATABASE_URL"

# Pipeline (local; uses Playwright)
python pipeline.py                              # all plans, full fetch+extract+summarize
python pipeline.py calpers --extract-only       # one plan, skip fetch
python pipeline.py --status                     # read-only summary

# CAFR refresh + investment extraction
python refresh_cafrs.py
python extract_cafr_investments.py

# Insights cycles (manual / backfill)
INSIGHTS_MODE=mock python -m insights.scheduler weekly --skip-scrape         # writes to tmp/sent_emails/
INSIGHTS_MODE=live python -m insights.scheduler weekly --skip-scrape         # real send via Resend
python -m insights.scheduler weekly --period 2026-04-19 --skip-scrape --force # force re-compose

# Daily Pension Digest (runs from GitHub Actions, not local Task Scheduler)
INSIGHTS_MODE=mock python -m insights.scheduler daily          # dry-run; writes to tmp/sent_emails/
INSIGHTS_MODE=live python -m insights.scheduler daily          # real send via Resend
python -m insights.scheduler daily --force                     # re-send today's digest

# Streamlit app
streamlit run app.py
```

## Architecture you have to internalize before editing

### The database is Neon Postgres, reached by `DATABASE_URL`

Cut over on 2026-08-21. `database.py` resolves the backend at import:
`DATABASE_URL` when set, otherwise the historical SQLite file at `DB_PATH`.
Every writer — the GHA crons, Render's Streamlit, the one local job — talks to
the same Neon database over the network. There is no deploy step for data; a
row is visible everywhere the moment it is committed.

Three consequences worth holding on to:

- **`db/pension.db` is no longer in git.** It is gitignored, still on disk
  locally, and preserved in history: `git show e0d6f45:db/pension.db > db/pension.db`
  recovers the exact file the migration was taken from. The 100 MB single-file
  ceiling, the pack bloat, and the multi-writer commit contention all went with
  it — as did `scripts/db_sync.py` and every DB-commit workflow step. The
  `boto3`/`moto` dependencies went with them too, then came back on
  2026-08-29 for an unrelated reason: R2 as a content-addressed *PDF object
  store* (`pdf_store.py`), not as the database-sync bus that was rejected.
  `boto3` is a runtime dependency and sits in `requirements.txt`; `moto[s3]`
  is test-only and sits in `requirements-pipeline.txt`, which is what CI
  installs — `requirements.txt` is what Render builds the public web
  service from.
- **`database.py` loads `.env` itself**, before resolving the URL, with
  `override=False`. Every entry point calls `load_dotenv()` *after* importing
  `database`, so a `DATABASE_URL` living only in `.env` used to be invisible —
  `import app` came up on SQLite with the variable sitting right there and
  nothing raised. Real environment variables still win, which is what GitHub
  Actions and Render supply.
- **An unset or empty `DATABASE_URL` silently means SQLite.** On a runner or a
  diskless Render service that is an empty file: the job reads nothing, writes
  nothing, and exits zero. Every DB-touching workflow declares the secret at
  *job* level so a step added later cannot miss it, and
  `tests/test_deployment_config.py` asserts that. If a deployment looks like
  total data loss, check this variable first.

Workflows still commit `notes/`, `cafr_summaries/` and
`data/asset_class_mappings.json` — those are files, not data, and the
`!cancelled()` guards on those steps survive for them. The guards' original
rationale (irreversible work living only on the runner until the commit
recorded it) is gone: rows are durable when written. What they still buy is
that one plan's data quirk, which makes an extractor exit 1, does not leave the
derived-data builds a day stale.

Two jobs run off machines rather than runners, on two different machines.
Windows Task Scheduler owns the weekly meeting-recordings catalogue
(`scripts/run_recordings.bat`); neither job commits or pushes anything, which
is what removed the recordings job's conflict-avoidance time slot.

The Mac mini owns `scripts/run_waf_plans.sh` — the plans no cloud runner can
reach, fetched from a residential IP. It writes straight to Neon, so there is
nothing to commit and nothing to deploy; if the mini is off for a month,
coverage stops advancing on those plans and nothing else degrades. Everything
it runs goes through the `Dockerfile.pipeline` container, so the host needs
only `git` and `docker` on absolute paths — launchd does not source
`.zprofile`, and a bare `docker` there is command-not-found.

**Its launchd agent is installed but deliberately not loaded.** Load it with
`launchctl load ~/Library/LaunchAgents/com.pensiongraph.wafplans.plist`, and
only once the four `R2_*` values exist: these are the plans nothing else can
re-fetch, so a run with retention off downloads the least recoverable PDFs in
the corpus and discards them. The runner warns and continues rather than
refusing, on the grounds that fetching without retention still beats fetching
nothing — which makes not loading the agent the actual safeguard.

**Re-extraction is no longer size-gated.** `MAX_STORED_CHARS` is 2,000,000 and
450 documents were truncated at the old 150k cap. Re-extracting them would have
added ~20.5 MB to a 68 MB file 11 MB from GitHub's hard limit; against Postgres
that constraint does not exist. What gated it was the source PDFs, which used
to be discarded after extraction; since 2026-08-29 the daily pipeline retains
every PDF it fetches in R2 (`pdf_store.py`, `documents.content_sha256`), and
`scripts/backfill_pdf_store.py` sweeps up the existing corpus. Re-extraction
is unblocked for anything the store actually holds — see
`docs/superpowers/specs/2026-08-29-pdf-retention-design.md`.

### `documents.extracted_text` is gzipped on disk — and deferred
The full extracted PDF text is the bulk of the database by 10× over everything else. `Document.extracted_text` uses a `GzippedText` `TypeDecorator` (`database.py`): callers see plain `str` both ways, but stored values are gzipped UTF-8 bytes (`impl=LargeBinary`, which is `BYTEA` on Postgres). It was introduced to stay under GitHub's file-size limit; that reason is gone, but it still cuts storage and transfer roughly tenfold over the network, so it stays. Legacy uncompressed `str` rows are returned as-is, so the model change was safe to land before the data migration. Implications:
- Don't run raw SQL like `SELECT extracted_text FROM documents` — you'll get gzip bytes. Always go through the SQLAlchemy ORM, or `gzip.decompress(row[0])` yourself.
- Aggregate queries like `LENGTH(extracted_text)` measure compressed bytes, not text length.
- `scripts/migrate_compress_extracted_text.py` is the one-shot migration; idempotent on the gzip magic header. Re-running it is safe.

**The column is mapper-level `deferred()`.** It is half the database (33.7 MB
gzipped over 4,257 rows) and most callers never read it, so an ordinary
`session.query(Document)` no longer fetches it. This is not a micro-optimisation:
on 2026-08-25, four days after the Postgres cutover, the project exhausted Neon's
5 GB monthly transfer quota, Neon suspended compute, and *everything* went down at
once — the Streamlit service, all eight GHA crons, and local shells, all with
`ERROR: Your project has exceeded the data transfer quota`. The single biggest
contributor was `queries.cafr_coverage_rows()`, which loaded 140 CAFR documents
(5.2 MB of blob) purely to count fiscal years and allocation rows, on a 300-second
Streamlit cache TTL — up to 1.5 GB/day from one function that never reads the text.

What this means when you touch document code:
- Reading `doc.extracted_text` still works and returns the same `str`. It emits an
  extra `SELECT` on first access per instance, and requires the object still be
  bound to a session — a detached `Document` raises `DetachedInstanceError` where
  it used to return text. `app.py` is safe within a rerun: `get_db_session()`
  hands each Streamlit script thread its own Session from a cached
  `scoped_session` registry, removed at the end of the run. (It was one
  process-wide Session until 2026-09-09, when two overlapping reruns
  rolling back and healing the same object crashed the Performance page
  with `IllegalStateChangeError`.) Objects that must outlive a rerun go
  through `st.cache_data`, which pickles them detached anyway.
- **If you loop over many documents reading the text, add
  `.options(undefer(Document.extracted_text))`** or you turn one query into N+1.
  `fetch_cafr`, `fetch_ips`, `discover_video_sources`, `summarizer.run_summarizer`
  and `database.get_unsummarized_documents` all do this already.
- Writing is unaffected — assigning to a deferred column does not load it first,
  so `extractor.py` needed no change.
- `tests/test_deferred_extracted_text.py` asserts the emitted SQL, not just the
  mapper state, because the bytes on the wire are what cost money. The N+1 is
  invisible on SQLite, which is how it would otherwise reach production unnoticed.

`IpsDocument.extracted_text` is deliberately left eager: 37 rows, 0.64 MB, read
by a monthly job. Not worth the N+1 risk.

### Reshaping a derived table drops it, and the live app must be restarted

`plan_asset_class_horizon` (and only it) changes shape by drop-and-recreate:
`build_performance_view._recreate_horizon_table_if_stale` compares the live
columns against the model and drops when they differ. That is the right call
for a table nothing is the source of record for — every row is rebuilt from
summaries, section reads and CAFR extracts in the same run — and `init_db()`
cannot substitute, because `create_all` skips a table that already exists, so
a new column lands in the model and not in Postgres and the first insert fails.

**The cost is that the drop happens under whatever is reading.** Render's
Streamlit holds a long-lived Session (`@st.cache_resource`) over a connection
pool, and Postgres raises on a cached plan whose relation has been dropped and
recreated — which surfaces as the page crashing on the Performance tab rather
than as anything that names DDL. Restart the Render service after a run that
reports "shape changed"; the line is printed for that reason.

### Layered packages, one DB, idempotent schema
`database.py` defines all 15 tables in one module. There is no migration framework. `init_db()` calls `Base.metadata.create_all(engine)` — adding a new model class and re-running `init_db()` on an existing DB just creates the missing tables. **Never write SQL ALTER TABLE migrations**; just add the SQLAlchemy class and call `init_db()`. Existing-row backfill is a one-off script.

### Two independent mock flags
`INSIGHTS_MODE=mock` (insights package) and `LLM_MODE=mock` (document/CAFR extraction) are unrelated. Tests' `conftest.py` sets both as autouse fixtures; production sets neither. When debugging an unexpected real-API call, check both env vars.

### Which model does what, and the summariser runs as a Message Batch
Three Claude models plus one OpenRouter model, all priced in `costs.PRICES`:
- **Haiku 4.5** — short or simple documents in the summariser
  (`choose_model`), vision OCR (`extractor.py`), the daily digest's per-plan
  paragraphs (`insights/daily.py`), IPS verification, the asset-class
  normaliser. Transcription and restatement.
- **Sonnet 5** — investment packs of 20k+ chars in the summariser, the
  weekly and monthly briefings, CAFR / IPS / performance-report extraction,
  the manager normaliser. Judgement over long inputs.
- **Opus 5** — quarterly and annual briefings only.

Sonnet 5 and Opus 5 (moved to on 2026-09-09, from 4.6) reject
`temperature`/`top_p`/`top_k` with a 400 and run adaptive thinking when
the parameter is omitted, billed as output. The policy here: **thinking
off** for summaries, the four extractors and the manager normaliser
(`thinking={"type": "disabled"}`), **adaptive at medium effort** for the
weekly/monthly/quarterly/annual briefings. With thinking on, the text is
not `content[0]` — go through `summarizer.message_text`. Their tokenizer
is ~30% heavier than 4.6's, so every `max_tokens` was raised by that
much; `costs.PRICES` keeps the 4.6 rows so old `api_usage` rows stay
reproducible. Haiku 4.5 is unchanged and still accepts `temperature`.
The SDK pin is `anthropic==0.125.0`: 0.42.0 predates the `thinking` and
`output_config` parameters.
- **DeepSeek V4 Flash via OpenRouter** — schema-constrained section reads,
  manual runs only (`llm_openrouter.py`).

`run_summarizer` submits every call in a run as **one Message Batch**
(`client.messages.batches`) and polls until it ends: nothing waits on a
summary, and batches bill at half the standard rate. Consequences:
- A duplicate of a text that is itself pending in the same run is held back
  and written as a `dedup:` row once the original returns, so the same text
  is never paid for twice within a batch.
- On `SUMMARIZE_BATCH_TIMEOUT_MIN` (default 180) the batch is cancelled and
  whatever finished is kept; the rest, like any `errored` result, is picked
  up by the next run. Refusals still become `document_skips` rows.
- The batch path bypasses the instrumented client, so it records its own
  `api_usage` rows with `batch=True`, which halves `cost_usd`. Nothing else
  on the row marks it: a reader pricing a batch row from its token counts
  and the list price gets double its `cost_usd`.
- `SUMMARIZE_MODE=sync` restores the one-call-per-document path for a local
  run where you want to watch summaries land one at a time.

### Test DB isolation does NOT reload the database module
`tests/conftest.py` rebinds `database.engine` and `database.SessionLocal` per-test using `monkeypatch.setattr`. Reloading the module would orphan the ORM classes and break SQLAlchemy's mapper registry. If you write a new test that needs DB isolation, follow this pattern — use the existing `_isolated_environment` (insights-style) or `tmp_db` fixture rather than instantiating your own engine.

### IPS pipeline is content-hash versioned (not FY-keyed like CAFRs)
`refresh_ips.py` runs locally only (Windows Task Scheduler, monthly). Unlike CAFRs which are FY-tagged, IPS is versioned by content hash: `IpsDocument` has `UNIQUE(plan_id, content_hash)`, so a plan accumulates a row each time the board publishes a new IPS, while same-content re-fetches dedupe silently. Discovery is fully automated — no manual URL curation in `known_plans.json` required: `fetch_ips.discover_ips_urls()` mines existing extracted documents for embedded IPS URLs, then site-crawls seed paths under `plan.website`. Each candidate is gated by a Haiku 4.5 verification call (`verify_is_ips()`) so adjacent policy docs (proxy voting, securities lending) don't pollute the table. `IPS_MODE=mock` short-circuits the LLM call for tests; production hits Anthropic at ~$1-2/cycle total.

### Cadences auto-publish, and they cascade
Since 2026-08-16 every cadence uses `cycle_common.finalize_and_send`:
compose → render PDF → (optionally write `notes/`) → email → `published`.
There is no approval gate, no magic link, no `publish-approved` workflow and
no reminders job. `finalize_for_approval`, `insights/reminders.py`,
`scripts/publish_pending.py` and `approval.issue_tokens`/`consume_token` are
all gone. The `approval_tokens` table remains in the schema, unused, as an
audit trail of past approvals.

Two flags on `finalize_and_send` carry the differences:
- `notify=False` — compose silently. **Only weekly uses this.** Weekly
  briefings go to nobody, but the weekly `Publication` row is what
  `monthly._gather_approved_weeklies` reads, and monthly raises outright
  when it finds none. So the weekly cron must keep running.
- `archive=True` — write the canonical `notes/` file that the app serves.
  Monthly/quarterly/annual set it; daily and weekly don't.

**The cascade is the thing to remember**: daily is standalone, weekly feeds
monthly, and monthly feeds both quarterly and annual. The `watch` cadence
(`insights/watch.py`, added 2026-09-09) is standalone too: a private
keyword-scan-plus-one-Sonnet-call note on Albourne mentions, consultant
RFPs and senior hires/departures over the last seven days of downloads,
`notify=True, archive=False`, sent to `APPROVAL_EMAIL_RECIPIENT` only. It
is deliberately absent from `subscribers.CADENCES` and the public Weekly
tab lists the `weekly` cadence by name, so it never reaches the site. Deleting a cadence
breaks the one above it a period later, not immediately.

### Archive / Drafts / Admin password gate
The Archive, Drafts, and Admin tabs are hidden from the tab strip entirely until the user enters the password set in the `ADMIN_PASSWORD` env var. The login form is a sidebar expander rendered by `_render_admin_login_sidebar()`; the predicate `_admin_unlocked()` drives whether the three gated tabs are appended to `main()`'s `tab_specs` list. Single shared password, session-state-sticky for the browser tab. Leave the env var unset for local dev (fail-open — tabs always present, no login UI). Set on Render to keep internal tooling, pre-editorial drafts, and the back-catalogue archive off the public site.

### Idempotency keys for cycles
- `Publication` is unique on `(cadence, period_start)`. `find_or_create_publication()` returns the existing row or creates a new one with `status="generating"`.
- `finalize_and_send()` raises if status isn't `"generating"`, so a re-run won't resend.
- To force a re-send, expire the existing publication first (or use `--force` on the scheduler CLI). Setting it back to `"generating"` directly works but bypasses the audit trail.
- The same idempotency pattern applies to `WeeklyRun` (unique on `period_start`).

### Daily Pension Digest — retired 2026-09-12
The `daily` cadence is no longer scheduled: `.github/workflows/daily-digest.yml`
keeps only `workflow_dispatch`, and `tests/test_daily_digest_unscheduled.py`
pins that. The code path (`insights/daily.py`, `insights.scheduler daily`)
stays for a manual one-off. Lookback state lives in the `daily_runs` table
(anchored on `MAX(sent_at)`), so a manual run after a long gap covers the
whole gap. Daily is standalone in the cadence cascade, so nothing above it
noticed.

Triggers (volume / keyword / reappearing-plan) used to route a busy day
through an approval email. Since 2026-08-16 they only *annotate* the digest
and are recorded in `daily_runs.triggers`; `daily_runs.approval_gated` is
now always False and kept solely so historical rows stay readable. Three env
vars still tune the rules: `DAILY_APPROVAL_DOC_THRESHOLD` (default 10),
`DAILY_APPROVAL_KEYWORDS` (default `"RFP,manager,search,investment policy"`),
`DAILY_REAPPEAR_DAYS` (default 30).

Note there used to be a *second* daily digest — `scripts/send_daily_digest.py`,
invoked from `daily-pipeline.yml` — which sent a separate email with regex
RFP alerts. It was removed with the RFP subsystem; `daily-digest.yml` is the
only digest now.

### Where each cadence runs
Render hosts one web service: Streamlit (`pension-plan-intelligence`), reading Neon over the network. The persistent disk is gone — it existed only to hold the committed SQLite file. All cron-style work runs off Render — mostly GHA, one local Windows Task Scheduler job:

| Cadence | Trigger | Where | Workflow / .bat |
|---|---|---|---|
| Daily document pipeline (137 plans) | cron 11:00 UTC | GHA | `.github/workflows/daily-pipeline.yml` |
| Daily Pension Digest | **retired 2026-09-12**, manual dispatch only | GHA | `.github/workflows/daily-digest.yml` |
| Weekly Insights composition (silent — feeds monthly) | cron Sundays 12:30 UTC | GHA | `.github/workflows/weekly-insights.yml` |
| Monthly CAFR refresh + structured extraction (~92 plans) | cron 1st of month 15:00 UTC | GHA | `.github/workflows/monthly-cafr-refresh.yml` |
| Monthly IPS refresh (auto-discover + verify via Haiku 4.5) | cron 1st of month 16:00 UTC | GHA | `.github/workflows/monthly-ips.yml` |
| Weekly meeting-recordings catalogue (discover sources → poll via yt-dlp → email digest; no video downloads) | Task Scheduler Sat 08:00 local | local Windows | `scripts/run_recordings.bat --no-downloads` |
| WAF-blocked plans (5 materials + 2 CAFR, from a residential IP) | launchd 07:30 local — **installed, not yet loaded** | Mac mini | `scripts/run_waf_plans.sh` |
| Monthly insights composition + auto-publish | cron 1st of month 18:00 UTC | GHA | `.github/workflows/monthly-insights.yml` |
| Weekly Watch — Albourne, consultant RFPs, senior moves (private: approval recipient only) | cron Sundays 13:00 UTC | GHA | `.github/workflows/weekly-watch.yml` |
| Quarterly insights composition + auto-publish | cron 1st of Jan/Apr/Jul/Oct 19:00 UTC | GHA | `.github/workflows/quarterly-insights.yml` |
| Annual insights composition + auto-publish | cron Jan 5 19:00 UTC | GHA | `.github/workflows/annual-insights.yml` |

**Every Claude-calling workflow starts with `python -m scripts.preflight_credit`** (since 2026-09-13): one Haiku call with `max_tokens=1`. An empty prepaid balance or a rejected key fails the job there, before any work, and emails the approval recipient; any other probe error warns and continues. Three silent lapses in September 2026 (09-01, 09-05 to 09-09, 09-11 to 09-12) are why — the pipeline went green producing only `dedup:` rows each time. `tests/test_preflight_credit.py` pins the step's presence and position in all eight workflows, which is also why the three mail variables now sit at job level in each of them.

GHA secrets that must exist for the cron entries to work: `DATABASE_URL`, `ANTHROPIC_API_KEY`, `RESEND_API_KEY`, `APPROVAL_EMAIL_RECIPIENT`, `APPROVAL_EMAIL_FROM`, plus `R2_ACCOUNT_ID`, `R2_ACCESS_KEY_ID`, `R2_SECRET_ACCESS_KEY` and `R2_BUCKET` on `daily-pipeline.yml` only. **If any one of the four `R2_*` values is missing, PDF retention is a silent no-op** — the pipeline still fetches, extracts and goes green, and nothing is retained. `fetcher.py` prints one line at the start of each run saying whether retention is on, and one at the end with retained/failed counts; that line is the thing to check. Local runs read the same names from `.env`. Schedules are UTC; ET drifts one hour between EDT and EST. The 1st-of-month sequence is still deliberate — CAFR refresh @ 15:00 UTC, IPS @ 16:00, monthly-insights @ 18:00 — but now only so monthly composes from fresh CAFRs, not because one job's commit has to reach another. They share a database.

### `!cancelled()` on the derived-data and file-commit steps

The workflows guard their later steps with `if: ${{ !cancelled() && ... }}`
rather than letting them default to `success()`. The original reason is gone:
irreversible work used to live only on the runner until a commit recorded it,
so skipping the commit discarded a whole day. Rows are durable when written
now.

What the guard still buys is worth keeping. The extractors exit `1` when *any
single item* fails — one Claude error out of ~138 documents is enough — and
without the guard that one quirk would skip the manager-roster and twin-snapshot
rebuilds, leaving the derived data a day stale, and skip the `notes/` /
`cafr_summaries/` commits, losing a briefing's published file even though the
`Publication` row says it went out. `!cancelled()` rather than
`continue-on-error` so the job still goes red and the failure stays visible;
only the discarding is removed.

Deliberate exception: `daily-pipeline.yml`'s digest email stays on `success()`,
to avoid emailing a digest for a failed run.

### Fund crowding tool (`funds/`), added 2026-10-22

Answers "who else is in this fund?" for a future AI IC member. Spec:
`docs/superpowers/specs/2026-10-22-fund-crowding-design.md`.

- `python -m scripts.build_fund_commitments` sends new commitment/hire actions
  from `summaries.investment_actions` to Haiku, which splits them into one item
  per fund. Results are cached by action hash in `fund_action_extracts`, so a
  run only pays for new actions. It then rebuilds `funds` and
  `fund_commitments` wholesale. Use `--rebuild-only` after editing a mappings
  file; it makes no model calls. It never reads `extracted_text`.
- **The cache key includes the Haiku model and the prompt** (`funds/extract.py`
  `_SYSTEM`). Any edit to the prompt, even a typo fix, re-extracts every action
  on the next run, the nightly one included (~3,800 actions, about $1.40), and
  prunes the old rows. Score a prompt change on real cases before committing it.
- **A false match is worse than a miss.** Identity (`funds/identity.py`) is
  manager + series + number, exact after normalisation:
  - different numbers are different funds, and a vintage year counts as a number;
  - parallel vehicles roll up to the main fund;
  - with no manager there is no key;
  - unnumbered funds match only within 365 days of the asking plan's own date.
- Fuzzy merges are human-reviewed only. `python -m scripts.propose_fund_mappings`
  edits `data/fund_mappings.json` (and `manager_mappings.json`), and James
  reviews the git diff. The nightly run never applies a fuzzy merge.
- Only `approved` rows are holders. `fund_commitments.fund_id` is null for a
  manager-only row, where no fund was named. Status goes by the wording first:
  past-tense "Committed $X to ..." is approved even in an agenda (CalPERS and
  SDCERS agendas carry transaction reports); a bare "Commitment of up to $X"
  is approved only in minutes.
- The MCP server is `funds/mcp_server.py` (stdio, reads Neon). Install it with
  `pip install -r requirements-mcp.txt` and register it with
  `claude mcp add fund-crowding -- <repo>\.venv\Scripts\python.exe <repo>\funds\mcp_server.py`.
  `mcp` stays out of `requirements.txt` (Render).
- The **Crowding** tab in `app.py` (`page_crowding`) is a window onto the same
  functions, behind the admin password. Its table, search and detail are an
  `@st.fragment`: every tab in this app renders on every rerun (`st.tabs` is
  eager), so without it each click re-ran all ~15 pages. `funds.query.overview`
  carries the whole ranked list and `fund_detail` does who-else and
  held-alongside in one pass, so the page makes two cached calls in all.
- Any extraction that names no fund although its text names a numbered one is
  asked again in batches of 10 (`build._retry_dropped_names`). In 40-action
  batches Haiku drops names it gets right on a second look: 309 on the
  2026-10-24 full re-extract.

### Coverage tab (`coverage_health.py`), added 2026-10-24

Admin-only. Board material per plan over time, and two kinds of gap:
- **Temporary.** Pipeline-wide: a run of complete weeks below a quarter of the
  median week (it flags the 13 Sep–11 Oct 2026 outage on its own). Per plan:
  overdue against the plan's own observed cadence, using the same thresholds as
  `queries.plan_reference_rows` (monthly 2 months, quarterly 4, sparse 6).
- **Structural.** No board material in 12 months. The reason comes from the
  WAF-blocked lists where one exists.
Board material excludes CAFRs, IPS documents and actuarial valuations, as in
`queries.aum_coverage`. It reads plan ids and dates only. The page alerts but
sends nothing; an email alert would be a separate job.

### Plan year notes (`yearnotes/`), added 2026-12-09

A note of 500 words or fewer per plan on the last twelve months: performance,
new private-market commitments, IPS changes, staffing, other developments.
Started with NYSTRS, NYCERS, NYCPPF and FDNY. Spec:
`docs/superpowers/specs/2026-12-09-plan-year-notes-design.md`.

```bash
python -m scripts.build_plan_notes nystrs nycers            # dry run: counts and a price, nothing spent
python -m scripts.build_plan_notes nystrs --refresh         # also fetch and extract first (free)
python -m scripts.build_plan_notes nystrs --refresh --approve --budget 3
python -m scripts.build_plan_notes nystrs --render --date 2026-12-09   # rebuild the PDF from the saved note, free
```

- **Nothing is paid for without `--approve`**, and `--budget` (default $5) is a
  hard stop. The first run of four plans cost about $4.90, two thirds of it the
  one-off Haiku read of each board document for IPS, staffing and other facts.
  Those reads are cached in `plan_note_fact_reads` by document and prompt hash,
  so a re-run pays only for new documents and the Sonnet write (~$0.05 a note).
  **Editing `yearnotes/facts.py` `_SYSTEM` re-reads every document.**
- Output is `plan_notes/<plan>_<date>.md` and `.pdf`. A note is saved only if
  every figure in it is found in the dossier it was written from
  (`yearnotes/checks.py`) and it is within 500 words. A note that is only too
  long after one retry has closing sentences cut by code; a note with an
  unsupported figure after one retry is refused.
- The PDF is a designed one-to-two pager (`yearnotes/pdf.py`): key-figure tiles,
  one-year return and commitments tables, sources in small print. A section with
  nothing in it is left out with its heading; the note never says what is
  missing. Refused drafts are kept in `plan_notes/rejected/` (git-ignored).
- **An asset-class return is used only if its document prints it on its own
  label's table row, and a benchmark only if it is on the index line directly
  below** (`performance.printed_near_label`, `benchmark_printed`). Summaries had
  filed an emerging-markets composite as non-US equity, the S&P 500's return as
  US equity, and a fund's own three-year return as its benchmark. About a fifth
  of city-fund rows fail the test and are dropped; `counts.unverified_rows` and
  `unverified_benchmarks` in the dossier say how many. Total-fund rows are not
  tested this way.
- `yearnotes.trace.trace(body, texts)` finds each figure of a note in the source
  text. Run it on a new plan's first note; code-computed sums and amounts
  rounded from full dollars are the expected misses.
- Performance views ("outperformed its benchmark") come from the summaries'
  per-figure notes with their figures stripped, so they are cheap but thin.
- **The number check proves a figure came from our data, not that the data is
  right.** The first run passed the check with three wrong figures, each an
  upstream mislabel, found only by reading the notes against the PDFs. Read a
  new plan's first note against its sources before passing it on.
- **The four New York City funds are filed under `nycrs_comptroller`** and told
  apart only by filename (`data/comptroller_fund_tokens.json`).
  `plan_asset_class_horizon` merges all five funds, so a city fund's
  performance is read document by document instead. The Comptroller's monthly
  report is the authority: a meeting-pack figure whose date is only the
  meeting date never displaces it, and such a total-fund figure is dropped.
  The report's filename month is the meeting month; its data is two months
  older, and the Comptroller skips months (none for 03, 04, 08 or 10-12 2026).
- **A city fund's commitment amounts are mostly blank, on purpose.** A
  `fund_commitments` row has one amount, and nearly half the Comptroller's rows
  are found in several funds' documents, so the amount is whichever fund's the
  build met first. A fund keeps the amount only when its own document states it.
- **`data/asset_class_mappings.json` files some programme totals as the total
  fund** ("Total Private Equity" -> `total`). The notes drop a total row whose
  source label names another class (`performance.names_another_class`); the
  mapping itself is unfixed and still feeds the Performance tab.

### Year review (`yearreview/`) and cheaper fact reads, added 2026-12-12

A corpus-wide review of the 12 months to the run date: total-fund and
asset-class returns, private-market commitments, and the year's policy,
people and governance items. It sits beside the January annual briefing, which
is prose from the monthlies. Spec:
`docs/superpowers/specs/2026-12-12-year-review-design.md`.

```bash
python -m scripts.build_year_review                          # price it, spend nothing
python -m scripts.build_year_review --approve --budget 45
python -m scripts.build_year_review --approve --skip-reads   # rewrite from what is already read (~$3)
```

- **The fact reads changed for the plan notes too** (`facts.reading_list`). A
  byte-identical copy is read once. A plan with minutes in three or more
  months is read from its minutes alone; a plan without is read in full. And
  the reads go as Message Batches at half price (`--sync` on
  `build_plan_notes` restores one call at a time). All plans priced at $33 on
  2026-12-12, against about $190 before. None of this touches the prompt, so
  no cached read was invalidated.
- Submitted batch ids are written to `tmp/*_fact_batches.json` before the wait.
  A run that dies while waiting collects those batches on the next run instead
  of paying again.
- **Tables are code, prose is Opus, and each section's prose passes the number
  check.** A section that fails twice is left out and the run exits 1.
- Year-ends are never pooled, a statistic needs 10 plans, and there are medians
  and quartiles but **no best or worst plan**: the ends of each list are where
  the mislabels are (DPFP private equity at 73%).
- A commitment counts only when a fund is named. "CalPERS Staff", $12.9bn of
  private credit, is a programme total.
- Never run it with `LLM_MODE=mock --approve` against Neon: the mock read
  stores a "Mock fact" row for every pending document.
- **A document with no meeting date is dated by its filename, not its download**
  (`sources.doc_date`, fixed 2026-12-17; the plan notes share it). Undated
  documents are mostly old archives: 1,950 of them sat in the 2026 window and
  supplied a third of the first review's facts. A document only its download
  dates (`sources.is_undated`) gives the review no facts at all.
- Also code, not model: the charts (`yearreview/charts.py`, placed where the
  markdown has `<!-- chart: name -->`), the topic counts, and the appendix row
  per plan, which the writer never sees. The consultant table's rows come from
  the writer, but each is kept only if the fact it cites names that firm.
- `scripts/run_year_review.bat` is the one-off Task Scheduler job
  (`PensionPipeline-YearReview`, 2026-12-14 12:00 local).

## Conventions worth knowing

- **Don't run `git add .`** — dozens of untracked scratch files at the repo root (`_cafr_*.json`, `*.log`, `data/known_plans.json.bak*`, screenshots, an empty stray `pension.db` at the repo root) are intentionally left out. Stage by name or path.
- **CAFR overrides** live in `_cafr_overrides.json` (committed) — manual `{plan_id: pdf_url}` map for plans where URL templates fail. Treat as config, not run-state.
- **Plan registry** is `data/known_plans.json` (committed). Optional fields: `cafr_url_template` (with `{year}`), `cafr_landing`, `cafr_url`, `playwright_wait_selector`, `sub_page_pattern`. The DB `plans` table doesn't store these CAFR fields; `refresh_cafrs.py` reads them from JSON at runtime.
  Discovery keys added 2026-10-27 (`fetcher.discover_document_links`): `{year}` in
  `materials_url`, `listing_pages`, `extra_pages` or `sub_page_pattern` is the
  current year (VPIC, SCERA, NYCPPF file each year in its own folder);
  `listing_pages` are crawled like `materials_url`, sub-pages included;
  `honour_base_href` resolves links against the page's `<base href>`;
  `json_html_field` + `link_base_url` read links out of a content API's JSON
  (NYCPPF). Meeting platforms whose links carry no extension (Diligent,
  OnBoard, Granicus, Portland efiles, AgendaSuite) are recognised by
  `DOC_URL_PATTERNS`. Two documents with one filename now get separate files;
  before that, `download_document` handed the second one the first one's bytes.
- **`db/pension.db` is a local leftover, not the database.** Since the 2026-08-21 cutover it is gitignored and nothing reads it unless `DATABASE_URL` is unset. The stray empty `pension.db` at the repo root is a separate, older accident — ignore both. The live data is in Neon.
- **Notes vs. publications**: `notes/` directory holds approved markdown briefings (committed, served by Streamlit); `tmp/sent_emails/` holds mock-mode email artifacts (gitignored).

## CI

`.github/workflows/test.yml` runs `pytest tests/ -q` on every push/PR with `LLM_MODE=mock`.
