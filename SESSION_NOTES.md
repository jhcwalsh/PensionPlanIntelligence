# Session notes

## 2026-12-09 — Plan year notes: design and plan

**Done**
- Designed a one-page, 500-word "year in review" note per plan for an investment professional:
  performance, new private-market and hedge fund investments, IPS changes, staffing, other developments.
  First four plans: nystrs, nycers, nycppf, fdny_pension.
- Spec: `docs/superpowers/specs/2026-12-09-plan-year-notes-design.md`.
  Plan (12 tasks): `docs/superpowers/plans/2026-12-09-plan-year-notes.md`.
- Task 1: `yearnotes/city_funds.py` + `data/comptroller_fund_tokens.json` map a Comptroller filename to its NYC fund; no match or two matches is unplaced.
- Task 2: `yearnotes/sources.py` sets the 12-month window and picks a plan's documents, adding a city fund's Comptroller documents; a document's place in time and the date its figures run to are kept separate.
- Task 3: `yearnotes/performance.py`. An ordinary plan reads the horizon table; a city fund is read report by report from its own Comptroller documents, keeping the benchmark and the gap to it.
- Task 4: `yearnotes/commitments.py`. Approved commitments in the five private-market and hedge fund classes, dated inside the window; a city fund takes the Comptroller rows whose evidence documents name it.
- Task 5: `plan_note_fact_reads` table and `yearnotes/facts.py`. Haiku reads each board document once for IPS, staffing and other facts; cached by document and prompt hash; every item's quote is checked against the text; short documents cost nothing; the budget stops the run before the next document.
- Task 6: `yearnotes/dossier.py` assembles performance, commitments (with totals), fact items, new IPS versions, the latest annual report's returns and a sources list into one JSON-able dict with an as-of date per section.
- Task 7: `yearnotes/checks.py`. The number check matches a note's figures to the dossier by value (rounding and million/billion scaling allowed, no arithmetic); dates, years, quarters, horizons and digits in names are not figures. The word check counts words, ignoring markdown markers.
- Task 8: `yearnotes/compose.py` and `output.py`. Sonnet writes only the prose of sections with content; code lays down title, coverage line, headings, as-of dates, fixed empty-section sentences and sources; a note failing the number or word check is retried once, then refused. Saved as markdown and PDF in `plan_notes/`.
- Task 9: `python -m scripts.build_plan_notes <ids>` prices the run and spends nothing without `--approve`; `--budget` is a hard ceiling; a plan with unread documents or a note that fails its checks twice is not written and the run exits 1.
- Task 10: `yearnotes/refresh.py` and `--refresh`. Free half fetches and extracts (OCR off) and checks for new annual reports; paid half summarises, section-reads new Comptroller reports, extracts new annual reports and rebuilds derived data, gated on its estimate. `scripts/read_sections.py` gains `--plan`.
- Task 11: the Comptroller's monthly reports were complete; the gap was that the fetcher read only page one of a 111-page library. Registry now lists pages 2-3, the fetcher reads `12.03.2026-` dates, and seven missed 2026 documents (four meeting packs) were backfilled.
- First real run: FDNY written, two notes refused for length, one held back by a garbled read. Fixed: writer aimed at 80% of the room; a garbled fact-read answer retried once; pack figures dated by their label; writer told a standing policy is not a change.
- Second run: NYSTRS and FDNY written; NYCERS and NYCPPF still over (511, 541 words). Added a word cap per section in the prompt and, after the retry, code cuts closing sentences (longest section first) until the note fits; the run reports each cut. Spec updated.
- Reading the notes: NYCERS and Fire both showed the same $256.5m to one KKR fund. A shared Comptroller commitment now gives its amount only to a fund whose own document states it, and is dated by that fund's own documents; a class with no sized rows has no total.
- Fixed a test left red by the previous commit (the instruction wrapped mid-phrase) and told the writer never to add figures up itself, after the NYCPPF note was refused for a $290 million sum of its own.
- Checking figures against source: the Fire pack's summary had filed the equity composite's 10.66% as the total fund's quarter, and a Police pack a PE IRR as the total. An undated pack figure now ranks below a dated one, undated total-fund figures are dropped, label dates in words are parsed, and the section is dated by known dates only.
- NYSTRS's note led with 'the total fund returned 13.5%': that is the private equity programme's return, filed as the total by data/asset_class_mappings.json ('Total Private Equity' -> total). The notes now drop a total row whose source label names another class, and the writer says so when there is no total-fund return. The mapping itself is NOT fixed and still feeds the Performance tab.

**Why**
- James chose the mix: performance and commitments from data already extracted; a cached Haiku re-read of
  board documents only for IPS, staffing and other developments. Sonnet writes; code checks every figure
  against the source data and the word count, and refuses to save a note that fails twice.
- The three NYC funds' investment material is filed under `nycrs_comptroller`, split by fund in the
  filename. The note maps documents to funds by filename at build time; nothing is re-filed in the database.

**Broken / unsure**
- `plan_asset_class_horizon` merges all five NYC funds into one set of rows under the Comptroller, so
  those rows cannot be trusted per fund. The note sidesteps it; the Performance tab still shows it.
- Comptroller monthly performance reports stop at the `09-2026` file (July data) and `03`, `04`, `08-2026`
  are missing. Cause not yet known (Task 11).
- Anthropic credit ran out again on 7-8 Dec; recorded spend here is only ~$12/month, so something else
  may be using the key.

**Next**
1. Build tasks 1-10, then find the missing Comptroller reports (Task 11).
2. Price the first real run and get James's go-ahead on the spend before running it (Task 12).

## 2026-10-27 — Coverage repair: 18 plans' discovery fixed

**Done**
- Triaged the 32 plans the Coverage tab flags (25 structural, 7 overdue): a read-only probe, then five
  read-only investigators, each testing configs in memory. Fixed 18 in `data/known_plans.json`; together
  they find ~870 new 2026-or-undated documents (sbcers 212, ers_texas 121, bcers_city ~22 after excluding
  old uploads, safppf 82, sbcera 53, vt_pension 46, fpdr_or 43...). Verified by discovery only; nothing downloaded.
- `fetcher.py`: platform links with no extension (Diligent, OnBoard, Granicus, Portland efiles, DERP slugs);
  four date shapes (20261021, 06262026, 26-10-14, march-10-2026), added last so no existing parse changes;
  `{year}` placeholder, `listing_pages`, `honour_base_href`, `json_html_field` + `link_base_url` (NYCPPF).
- Bug fixed on the way: `download_document` reuses a file already on disk under the same name, so two
  documents both named `Open-Agenda.pdf` (BCERS) or `Agenda.pdf` (Granicus) got one file's text. Names now
  get a URL hash when they collide or come from link text.
- `wv_imb`, `gmebs_ga`, `fdny_pension` marked `no_materials` (nothing public; FDNY is YouTube only).

**Broken / unsure**
- Tested from a residential IP only; GHA runs from a datacentre. NYCPPF (Akamai), sbcers (Cloudflare),
  fcera_ca and inprs (Playwright) are the likeliest to fail there. Check the first pipeline run after push.
- Not fixed: vcera (PrimeGov needs an API adapter), surs_il (minutes are now HTML posts, not PDFs),
  mcers_md's pre-2026 `/archival-document?` links. bcers_md stopped posting after March; wrs_wy only posts
  approved minutes, late; mcera waits on the Mac mini job.
- Phantom plans, awaiting James: `ocers_fl` duplicates OCERS California (same page; its 5 documents,
  IPS, video source and performance rows are OCERS's), and `rcera_ca` (Riverside County is in CalPERS).

**Next**
1. Push, then read the next daily pipeline log for the 18 plans; move any that fail from GHA to the mini list.
2. Remove the two phantom plans and reassign ocers_fl's 5 documents to ocers (live data; James's call).
3. PrimeGov adapter for VCERA; HTML-minutes support for SURS.

## 2026-10-24 — Fund status tightened and re-extracted; Crowding faster; Coverage tab

**Done**
- Fund status: the Haiku prompt now goes by wording first, so past-tense "Committed $325M to Lux IX" in a
  CalPERS agenda is approved. A bare "Commitment of up to $X" in an agenda or board pack is never a
  holder, and that is enforced in code (`build._status`) because Haiku broke the rule about 27% of the time.
- The cache key includes the model and the prompt, and stale rows are pruned. Any prompt edit re-extracts
  everything on the next run (~$1.40).
- Full re-extract (3,832 actions) dropped fund names for 309 actions that Haiku names correctly on a
  second look. `_retry_dropped_names` now asks again in batches of 10; it was run on the live cache too.
- Result: funds 1,043 → 1,131, approved holder rows 927 → 1,050, funds with 2+ holders 97 → 104.
  Prompt eval on 30 labelled real cases: 24 → 26 right; the 4 left are proposed-vs-pipeline only.
- Review sheet quotes the approving document. The three "false approvals" in the 22 Oct review were right
  all along: the sheet had quoted an earlier agenda row.

**Broken / unsure**
- About 90 old holder rows changed key, because names now parse differently; spot-checked, not reviewed one by one.
- LACERS "Notification of commitment ... (referenced from Sept 8 minutes)" rows dropped to proposed.
  Probably a miss, not a false holder.

**Crowding speed**
- Table, search and detail are now an `@st.fragment`. Every tab renders on every rerun, so each click used
  to re-run all ~15 pages. `overview()` carries the full ranked list (class filter makes no query) and the
  new `fund_detail()` makes one pass: cold first load ~1.7s → ~0.65s, a new fund 0.46s → 0.33s.
- The full app never reached idle in a local browser in 15 minutes, before and after the change, so the
  per-click gain in the full app was not measured. It's the same unexplained local stall as on 23 Oct.

**Coverage tab** (admin only, `coverage_health.py` + `page_coverage`)
- Weekly intake, a plan × month heatmap, balance against AUM, and a per-plan table across every dataset.
  It flags pipeline outages, overdue plans and structural gaps. On its own it finds the 14 Sep – 11 Oct outage.
- Review findings: 125/150 plans have board material in 12 months (91% of AUM, 88% over 90 days); the top 10
  plans hold 43% of documents (Metro Nashville 601); 25 plans ($499bn, 9% of AUM) are structural gaps;
  7 overdue (ERS Texas, SCERS, Wyoming...); performance reports from 1 plan; recordings for 45.
- Recordings: the weekly catalogue hung on 10 Oct and failed on 17 Oct (`git pull` refuses a dirty tree);
  downloads have been off by design since July. Asked James about downloads and the `git pull` fix.
- Later: `run_recordings.bat` now pulls `--ff-only` and carries on with local code if the pull fails (it
  never rebases unpushed commits). Deleted the dead PensionPipeline-Daily/-IPS/-Monthly scheduled tasks
  (their .bat files were gone; they failed every run). Pushed to origin.

**Next**
1. Recordings: add a per-source timeout (the 10 Oct run hung at source 71 of 95); decide on downloads.
2. An email alert from the coverage checks, and why the full app never settles locally.

## 2026-10-23 (later) — Fund Crowding tab in the app (admin only)

**Done**
- New `Crowding` tab behind the admin password (`app.py: page_crowding`): headline strip, most-crowded
  table with asset-class filter, fund search, and a fund view with a commitment timeline, each holder's
  board quote linked to its source document, pending votes and "also held by these plans".
- `funds/query.py`: `most_crowded()` and `overview()`; holder rules shared with `who_else_is_in`
  (`_split_rows`), so the page, the MCP tool and the ranking can't disagree. Fund dicts now carry `key`.
- Tests: `tests/test_crowding_page.py`, 4 new in `tests/test_fund_query.py`. Suite 1,186 passed.

**Why**
- Admin-only until the "approved" test is tightened (about 3 in 120 holder rows are really proposals).

**Broken / unsure**
- Checked in a real browser via a page-only harness, not the full app: locally the full app stalls on
  the CAFR tab for 8+ minutes, and does so at HEAD without this change too. Unexplained; worth a look.
- Example of the status issue: San Diego's "Approved $20 Million Commitment" to FP VIII is filed as proposed.

**Next**
- Push so it reaches Render (James's call). Then tighten the status prompt and re-extract (~$1.40).

## 2026-10-23 — Fund aliases applied (Summit dropped), tables rebuilt

**Done**
- Committed `data/fund_mappings.json` (112 aliases, 42 separate pairs) and `data/manager_mappings.json` (241 new spellings).
- Summit Partners Growth Equity XI -> Summit Partners XI dropped at James's call and moved to `separate`, so it isn't proposed again.
- Rebuilt on Neon (`--rebuild-only`, no model calls): funds 1,154 -> 1,043, commitments 1,350 -> 1,271,
  manager-only 461 -> 453, dropped 200 -> 214 (new "not a manager" spellings such as "Various" now drop).

**Why**
- The report lists 123 proposal lines; keys proposed twice kept the later, broader target, hence 112 aliases.

**Next**
- Nightly step now on master (revert of the hold commit e32256a, at James's say-so) and pushed;
  first nightly run is the check. Optional: a Streamlit "most crowded funds" view.

## 2026-10-22 — Fund crowding tool built ("who else is in this fund?")

**Done**
- Spec `docs/superpowers/specs/2026-10-22-fund-crowding-design.md`, plan `docs/superpowers/plans/2026-10-22-fund-crowding.md`.
- `funds/` package: identity rules (`identity.py`), Haiku per-fund split (`extract.py`), table build (`build.py`),
  queries (`query.py`), stdio MCP server (`mcp_server.py`). New tables `fund_action_extracts`, `funds`, `fund_commitments`.
- Scripts: `build_fund_commitments` (nightly-ready), `propose_fund_mappings` (reviewed path), `fund_review_sheet`.
- Live on Neon: 3,664 actions extracted for $1.40. 1,154 funds, 1,350 commitments, 76 plans.
- Precision sample of 50 funds: 0 false merges (`docs/superpowers/notes/2026-10-22-fund-crowding-review.md`).

**Why**
- James: a false match is worse than a miss. Holders are approved only; unnumbered funds match within 12 months.
- An Opus review caught a real false-merge bug (Carlyle Realty VIII = Carlyle Partners VIII) and five others; all fixed with tests.

**Broken / unsure**
- Nightly step is on branch `fund-crowding-nightly`, NOT master. Merging and pushing it is James's call.
- Uncommitted for James: 123 fund aliases + 241 manager spellings (`data/*.json`). Read the by-name list first:
  `docs/superpowers/notes/2026-10-22-fund-alias-proposals.md` (one doubtful: Summit XI).
- About 3 in 120 "approved" rows read like consideration, not a vote. Amounts are indicative.

**Next**
- James reviews the sheet and the alias diff, then merges the nightly branch.
- Optional: tighten the Haiku status prompt and re-extract (~$1.40); a Streamlit "most crowded funds" view.

## 2026-10-17 — CAFR actuarial gaps filled; perf-row losses diagnosed; zero-coverage probe

**Done**
- Actuarial extraction for the 91 latest-per-FY CAFRs with no `cafr_actuarial` row: 68 sent in one batch,
  all saved ($3.19). 20 had no locatable section and 3 had no PDF.
  - Latest CAFR per plan with a funded ratio: 50 → 111 of 138. A sample of values looks plausible, with no outliers.
- Backups and one-off scripts from 16–17 Oct moved to `backups/2026-10-16-fulltext-resummary/`.
  `backups/` is now in `.gitignore`.
- Today's daily pipeline was green (13:59 UTC), so the roster has picked up the merged manager names.
  Credit preflight is OK for Sunday's weekly.

**Broken / unsure**
- The re-summary's perf-row drops are real, not duplicates. On 272 docs, rows fell 3,672 → 2,435.
  - The full-text summaries keep headline rows and drop manager-level and secondary-period rows
    (e.g. pmpf_pa manager returns, mcera FYTD/YTD).
  - Proposed fix, no spend: old rows plus new rows for asset classes the old data lacked (+958),
    about 4,630 rows. Not applied yet.
- Zero-coverage probe (top 10 by AUM, read-only):
  - sf_sfers is registry-only: point it at the full-board page.
  - psprs_az needs `scan_embedded_urls` plus `MIN_DATE` applied before the 50-link cap.
  - sbcera (Legistar) and vcera (PrimeGov) need fetcher patterns.
  - nycppf/fdny are blocked by Akamai's headless check, even from a residential IP.
  - mn_pera, wv_imb and surs_il publish nothing fetchable for 2026.

- Later (James's OK): perf-row merge applied. 272 docs went from 2,435 → 4,630 rows, plus 6 dedup copies.
  The script and the pre-merge rows are in `backups/`. The performance view was rebuilt with no shape change.
- Later: sf_sfers registry now points at the Full Board index and follows its two newest year pages.
  Discovery-only check: 29 links, 11 from 2026 (Jan–Oct agendas and minutes). The daily pipeline fetches
  them next run. Investment Committee pages are not followed (no 2026 IC page exists yet).

- Later: psprs_az fix. Its PDFs sit in `<select>` options, so it now uses `scan_embedded_urls`, plus a new
  per-plan `exclude_url_pattern` (drops the one-page meeting notices).
  - `fetcher.run_fetcher` now applies `MIN_DATE` before the cap, and the cap counts documents added
    this run, not links looked at. Sliced first, a plan with more than 50 current links filled every slot
    with ones already stored and never reached the rest.
  - 3 new tests in `test_fetcher_retention.py`.
  - Discovery check: 149 current PSPRS links, 50 new on the first run, no notices.
  - Risk: any other plan that was stuck behind the old cap will also start fetching more. That is
    summariser spend on the next daily run.

**Next**
1. Push the PSPRS commit (held back for the spend question).
2. Check Sunday's weekly published (first since 30 Aug), and that SFERS docs arrived.
3. Legistar (sbcera) and PrimeGov (vcera) discovery.

## 2026-10-16 — Board-material catch-up, and full-text re-summaries of 892 long packs

**Done** (Neon only; no repo code changed)
- Freshness review: the daily pipeline is healthy, and 310 docs arrived in the catch-up after the outage.
- Ran `pipeline.py --extract-only --retry-failed`, then re-downloaded failed docs that had no copy anywhere
  into R2 and re-extracted them. 83 recovered; $2.49.
- 141 still fail: 113 dead links, 13 not PDFs, 6 scanned board packs (OCR is off for that type),
  and the rest WAF or timeouts.
- Checked that the Sunday 18 Oct weekly will run now that the key fix (7c4b000) is in place and credit
  is live. It covers 11–17 Oct.
- Re-summarised 892 of 904 long board packs, agendas and minutes on Sonnet 5 in batch mode. Each now
  reads up to 400k chars instead of 50k. $87.11.
  - Investment actions 2,192 → 3,359 (+53%), decisions 4,571 → 5,558 (+22%), performance rows 6,506 → 7,343 (+13%).
  - 13 `dedup:` copies were refreshed to match.
- Performance reports: nothing to spend on. All 23 unextracted ones are excluded on purpose (DC menus,
  mistagged docs).

**Why**
- API credit was due to expire, and the 50k excerpt cut most packs before the investment sections.
- James chose this and the perf-report check, not the CAFR actuarial gaps or manager normalisation.

**Broken / unsure**
- 272 docs now have fewer perf rows than before; not checked. Probably duplicate tables in the old excerpts.
- 2 docs hit JSON truncation and fell back to a 20k excerpt, which may be worse than the old summary.
- 12 kept their old summaries (filename skips or errored results).
- The old summaries are backed up only in the session scratchpad (`summaries_backup_before_fulltext.json`),
  next to the one-off `resummarize_full.py`. Neither is committed.

- Later: ran `scripts.normalize_managers` ($0.69, 23 calls): mapped the 1,325 new manager names
  (1,061 managers, 264 rejected as funds, placeholders and similar) in `data/manager_mappings.json`.
  Distinct canonicals went from 581 to 1,239; the 1,156 old entries are unchanged.
  - Each batch is canonicalised on its own, so near-duplicates such as "State Street" vs "State Street
    Global Advisors" survive, and a few combined strings ("Baillie Gifford; State Street...") are kept whole.
  - The nightly roster build and the app read the committed file, so nothing changes in production until it is pushed.
- Later: cross-batch cleanup. A single Sonnet call over all 1,239 canonicals proposed 122 merges.
  - Vetoed 6 wrong ones (Meadow, Lightstone, NB Eagle, Clearwater Advisors, and two combined strings).
  - Pointed Stonepeak and Stellex at the firm rather than a fund, and flipped Callan Associates to "Callan".
    `test_build_manager_roster` reads the live file and expects "Callan".
  - Canonicals went from 1,239 to 1,123 (166 raw entries rewritten). The one-off script, merge list and
    pre-merge copy are in the session scratchpad.

**Next**
1. Spot-check 3–4 of the docs that lost perf rows; check that Sunday's weekly published.
2. Push so the roster picks up the new manager mappings.
3. Probe the top zero-coverage plans (SFERS, NYCPPF, MN PERA, SURS, WV IMB, SBCERA, FDNY, PSPRS).

## 2026-10-15 — CAFR outline locator: flat, stitched and scrambled bookmarks

**Done**
- `extract_cafr_investments._locate_via_toc` (also used by the actuarial extractor): a bookmark naming a
  section ("Investment Section") now wins over looser matches; the earliest one not on a contents page is
  taken, and the range ends where the next other section starts. Page-less bookmarks (-1, PDFs stitched from
  separate files) take their children's first page (`_toc_page`). 3 new tests; the ipopif_il fixture now
  has a real contents page and a next section, and expects 56-73 as the real PDF gives.
- lacers 29-103 -> 84-99 (allocation 13 -> 7: the 6 dropped rows were actuarial-note duplicates; returns
  unchanged). pers_phoenix 18-82 -> 61-84 (allocation 15 -> 21, performance 26 -> 97). Backup in scratchpad.
  +42 asset-class mappings; both twins rebuilt. Actuarial extracts were already on the right pages.

**Why**
- pers_phoenix's flat outline put "Consultant's Report" at the section's own level and page, so the range
  was empty and text search took an org chart. lacers's section bookmarks had no page at all.

**Broken / unsure**
- Old vs new over all 137 latest CAFRs: 12 change, every one checked against its dividers and right.
  Not yet re-extracted: ipopif_il, nmerb, vrs (0 rows), nv_pers (0/2), kpers_ks (no returns) all sat on
  1-3 page ranges; bcers_md, hpops, or_pers, pera_colorado have rows but wide ranges. Actuarial extracts
  for the changed plans are already on the right pages.

- Later: those 9 re-extracted on their latest CAFR only ($0.71 with the mappings). ipopif_il 0 -> 22/8,
  nmerb 0 -> 19/94, vrs 0 -> 10/31, nv_pers 0/2 -> 6/33, kpers_ks 8/0 -> 8/43 (allocation/performance);
  the four wide ones about level. +49 mappings, 9 twins rebuilt. Backup in scratchpad.

- Later: FY2024 redone for nv_pers (0/1 -> 5/29), or_pers (pages 5-120 -> 107-120, 8/11 -> 8/30) and vrs
  (0/0 -> 10/111). +21 mappings. ipopif_il has no FY2024: its second "FY2025" document (id 3109) is the
  same report at another URL, with an empty extract. The app uses the good one (4925).

- Later: ipopif_il duplicate document 3109 deleted (James's OK) with its extract, summary, section reads,
  derived performance rows and 15 `performance_observation` rows (a table only the unmerged pdf-retention
  branch writes; all 15 values also sit on 4925). Its 3 refresh-log rows kept, unlinked. Backup in scratchpad.
  The PDF file and R2 object are 4925's too (same hash) and were left alone. Performance view rebuilt.

- Later: ipopif_il's `cafr_url_template` replaced by `cafr_url_by_year` (2024, 2025). Each report has its
  own /Resources/<id>/ and the path after it is ignored, so the template fetched the current report for any
  year. Neon document 4925's URL corrected from the made-up ".../2024-2026/" to the real 2024-2025 link.
- Later: full CAFR refresh run locally (monthly workflow steps): 0 new, 133 already have, 10 no URL, 2 failed
  (ers_hi, trs_texas, as before); FY2026 links all 404 as expected before December. Investment step found
  only the 15 long-standing skips; actuarial re-read 3 (lacers, bcers_md, pers_ms). $1.21.

**Next**
1. Add ipopif_il's FY2026 link to `cafr_url_by_year` when the report appears (with the other curated plans).

## 2026-10-14 — ct_trs's "FY2026 CAFR" was its actuarial valuation

**Done**
- Neon document 3128 (`sr_actval25.pdf`) retagged from `cafr` FY2026 to `actuarial_valuation`, fiscal year
  cleared. Its summary and section read are kept. ct_trs now shows "Missing CAFR" on the coverage page.
- `data/known_plans.json`: dropped ct_trs's `cafr_url` (it pointed at the valuation) and noted why.
- `database.NON_MEETING_DOC_TYPES` replaces three copies of `["cafr", "performance"]` (meeting feed,
  Activity tab, notes count) and includes the new type; `queries.BOARD_MATERIAL_EXCLUDED_TYPES` too.
  New test in `tests/test_queries.py`. Performance view rebuilt.

**Why**
- CT TRB publishes no standalone annual report; TRS sits in the State of Connecticut ACFR. The static
  `cafr_url` re-claimed the valuation each month as "already have FY2026", so the gap was invisible.

**Broken / unsure**
- The valuation's FY2024 total return (11.49%) still feeds the performance view; it is a real figure.

**Next**
1. Tighten the lacers and pers_phoenix Investment Section ranges.

**Later the same day: registry edits now reach the database.** `database.upsert_plan` updated nothing on an
existing row, so Neon had drifted: 53 materials URLs, 12 websites and SamCERA's abbreviation were stale. It
now writes every registry key present in the entry (absent keys left alone); new `tests/test_upsert_plan.py`.
Neon synced once by hand (0 fields differ) and 13 twins rewritten. The daily pipeline keeps cloud plans in
step from now on; WAF-blocked plans only sync when the Mac mini job runs, which is still not loaded.

## 2026-10-12 — Catch-up after the month-long cron outage

**Done**
- Neon `plans.fiscal_year_end` set to match the registry for the 24 corrected plans; twins rebuilt.
- After the first green daily pipeline since 13 Sep (GHA, 21:35 UTC), ran the monthly-cafr-refresh steps
  locally against Neon: 76 FY2025 CAFRs saved, 71 investment extracts, asset-class mappings (+329), twins.
- Q3 2026 quarterly composed from the July and August monthlies, published and emailed.

**Why**
- A weekly reads "downloaded in the last 7 days" from when it runs, whatever period it is labelled with, so
  missed weeklies cannot be backfilled: five would all hold today's catch-up. James chose to skip the
  September monthly; September's meetings reach readers via the 18 Oct weekly and the October monthly.

**Broken / unsure**
- Fixed 2026-10-13: DPERS/ACERA crash. The model sometimes sends an array as a JSON string (on DPERS the
  whole result inside `asset_allocation`); `_normalize_payload` decodes it. The crash also leaked a
  row-less extract into the next commit, blocking retries; both extractors now roll back. Both re-extracted.
- Fixed 2026-10-13: the text-search locator took the contents page as the Investment Section. It now
  skips pages naming 2+ sections and prefers "Investment Section" over a bare "Investments" label.
  13 empty extracts re-extracted, all with rows now; 22 others with rows get tighter ranges on a --force run.
  Still wide: lacers (29-103, no real header) and pers_phoenix (18-82, an org chart names the section).
- Asset-class mappings refreshed for the re-extracted rows (+74), twins rebuilt for the 15 plans.
- Re-extracted the 21 CAFRs whose old range was cut short: performance rows up sharply (lacera 2 to 92,
  ri_ers 4 to 74). epcp_tx came back empty (its exhibits are images) and was restored from a backup.
  +52 mappings; twins rebuilt.
- ct_trs holds its 2025 actuarial valuation tagged as an FY2026 CAFR (fixed 2026-10-14).

**Next**
1. Make `upsert_plan` update registry fields, so registry fixes reach the DB.

## History

- 2026-10-11 — Every cron but weekly-watch had stopped since 13 Sep (preflight ran before the API key was
  set); fixed, and 74 plans given a curated FY2025 CAFR URL (`cafr_url_by_year`). Neon `plans.fiscal_year_end`
  still 06-30 for 24 plans whose JSON was corrected; `upsert_plan` only inserts.
