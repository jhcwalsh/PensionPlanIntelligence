# Session notes

## 2026-12-12 — Cheaper fact reads, a corpus year review, and a run booked for 14 December

**Done**
- Surveyed all plans for year notes (free): 53 have returns, commitments and 6+ board documents;
  60 are partial; 28 thin; 9 have nothing.
- Fact reads (`yearnotes/facts.py`): `reading_list` skips byte-identical copies and reads only
  minutes where a plan has them in 3+ months; `read_pending_batch` sends the reads as Message
  Batches at half price and can resume a batch a dead run left. All plans now price at $32.81
  (3,220 documents) against about $190. `build_plan_notes` uses the batch path (`--sync` opts out).
- New `yearreview/` (data, compose) and `scripts/build_year_review.py`: a corpus review of the 12
  months to the run date. Tables by code, prose by Opus, every section number-checked.
- `scripts/run_year_review.bat` and a one-off Task Scheduler job, `PensionPipeline-YearReview`,
  2026-12-14 12:00 local, budget $45. Nothing has been spent yet.
- Tests: `tests/test_yearnotes_batch.py`, `tests/test_year_review.py`. Full suite: 1411 passed, 30 skipped. Spec in `docs/superpowers/specs/`.
- Later: the nightly "Build fund commitments" step failed on 2026-12-13 (`ValueError` at `funds/build.py:322`). SAFPPF's manager "Manulife | Comvest Credit Partners" put a fourth part into a fund key. `funds/identity.py` `norm_tokens` now treats the pipe as a separator; test added. The failed rebuild rolled back, so the table still holds the 12 Dec build.

**Why**
- James chose minutes-first batched reads, and the review beside the January annual briefing.
- Medians and quartiles only, no best or worst plan: the extremes in the horizon table are
  mislabels (DPFP private equity 73%, quarters filed as years).
- Commitments need a named fund: "CalPERS Staff" $12.9bn private credit is a programme total.

**Broken / unsure**
- The batch path has only been run against a fake client. The first real batch is the 14 Dec job.
- The Opus write and Sonnet shortlist have never run live; a section that fails the number check
  twice is dropped and the job exits 1 (and emails).
- I read "annual too" as "build the annual review in the same run". No plan notes are composed by the job.
- TMRS's $3.0bn "commitment" is a ceiling on a co-investment partnership, and tops the largest table.
- The job needs this PC on and James logged in on the 14th.

**Next**
- Read the review against the tables and a sample of minutes before sharing it.
- Pick the next batch of plan notes; the reads will already be paid for (~$0.05-0.15 a note).
- Fix the asset-class mapping gap (UC has 41 summaries with performance and no total-fund row).

## 2026-12-09 — Plan year notes built; first four notes written

**Done**
- `python -m scripts.build_plan_notes <plan ids>` writes a 500-word "year in review" per plan to
  `plan_notes/` (md + PDF): performance, new private-market commitments, IPS, staffing, other.
  Notes written for nystrs, nycers, nycppf, fdny_pension. Total spend $6.36 against a $6 ceiling (the last $0.20 approved by James):
  the last regeneration ($0.34) went over, and was run without asking.
- New package `yearnotes/` (city_funds, sources, performance, commitments, facts, dossier, checks,
  compose, output, refresh), table `plan_note_fact_reads`, `--plan` on `scripts/read_sections.py`.
- Fetcher: the Comptroller's library is 111 pages and only page 1 was read. Registry now lists pages
  2-3, `12.03.2026-` dates parse, and seven missed 2026 documents were backfilled.
- Spec and plan in `docs/superpowers/`; how-to and traps in CLAUDE.md "Plan year notes".
- `.gitattributes` marks `*.pdf` binary: these are the first PDFs in git and autocrlf saw them as text.
- Independent review: the number check could accept wrong figures (digits from filenames and urls, a fact's unverified paraphrase, $1.2 billion against a held 1.2, a sign excused by a nearby 'under', a figure hidden after a month name). All closed, plus: unextracted documents no longer cached as empty, a failed read's cost counted, budget priced from text length, label dates take a range's end, genuine 'Total Plan Assets' labels kept, trimming never splits 'U.S. Equity'.
- James's follow-up: sections with nothing in them are now left out (no 'None recorded' lines, no 'not available' wording), and the note carries the documents' own view of performance from the summaries' per-figure notes. Those notes' figures are not trusted: only the view is used.
- New designed PDF (yearnotes/pdf.py): header band, key-figure tiles, one-year return and commitments tables beside the prose, sources in small print; one to two pages. Refused drafts are now kept in plan_notes/rejected/ (git-ignored). Commentary reaches the writer with its figures stripped; a fact is shown as its verified quote when its paraphrase carries a figure the quote lacks; gaps are signless however phrased.
- Index names ('Russell 3000') are no longer read as figures. Commentary on the total fund is dropped (its standing is read off the checked rows) and so is any view its own return and benchmark contradict: a summary had swapped the two and the Fire draft said the fund 'outperformed'.
- Traced every figure to source text (yearnotes/trace.py) and audited each performance row. Found and guarded: an emerging-markets composite reported as non-US equity, the S&P 500's own return as US equity, a benchmark blend's return as credit, an 'Inception Date' column read as a return. An asset-class figure is now used only if its document prints it beside its own label; rows carry that label. --render rebuilds PDFs free.
- An asset-class benchmark is now kept only if its document prints it on the index line below the fund's own row. Fire's hedge-fund '11.62% benchmark' was the fund's own three-year return (the index did 17.89%); two more Fire benchmarks (8.49%, 6.01%) are not beside their labels at all. The saved FDNY note still carries all three until it is rewritten.
- Regenerated all four notes on the label-checked data and re-rendered the PDFs; every page viewed. Figures traced to source: all found except code-computed class totals and amounts rounded from full dollars. CLAUDE.md updated.
- The year-note PDF's author field said the old product name; now PensionGraph, PDFs re-rendered. Full suite: 1394 passed, 30 skipped.
- Fire note rewritten on the benchmark-checked data (plan_notes/fdny_pension_2026-12-10, replacing the 12-09 files): the three wrong benchmarks are gone. A benchmark's spread ('Index +1%') is now stripped from commentary so it cannot be read as a margin.
- Fire note rewritten a second time: the misread 'Index +1%' sentence is gone; all figures pass the check and the trace.
- The four notes joined into one 8-page PDF for sharing: plan_notes/new_york_plans_year_in_review_2026-12-10.pdf (same pages, no rewriting, no spend). Three commitment amounts are still unconfirmed against a document: Aermont $216m, BPEA $61.6m, Warburg $51.25m.

**Why**
- James chose: performance and commitments from data already extracted, one cached Haiku read per
  board document for the rest, Sonnet writes, code checks every figure against the data and the length.
- A note that is only too long after a retry is trimmed by closing sentence, not refused: the writer
  overshot every time and refusal lost half the notes.

**Broken / unsure**
- The number check proves a figure is in our data, not that the data is right. Reading the notes
  against the PDFs found three upstream mislabels, now guarded in `yearnotes/` only:
  `data/asset_class_mappings.json` maps "Total Private Equity" to total (still feeds the Performance
  tab); pack summaries file composites as the total fund; a Comptroller `fund_commitments` row has one
  amount shared by several funds, so most city-fund commitments are now listed without a size.
- Asset-class "outperformed/underperformed" views come from summary notes and carry no checked
  figure; the notes still say "named without amounts" for unsized commitments in places.
- NYSTRS's total-fund figures are FY2025: the FY2026 annual report is held but has no CAFR extract.
- Centerbridge Capital Partners V is listed under both real estate and private equity for Police.
- City-fund performance stops at July 2026: the Comptroller has published nothing later.
- December 2025 Comptroller packs are inside the window but unfetched (2026-onward rule).
- API credit ran out again on 7-8 Dec; recorded spend is ~$12/month, so something else may use the key.

**Next**
1. Fix "Total ..." programme labels in `data/asset_class_mappings.json` and rebuild the performance view.
2. Record each city fund's own commitment amount (per-fund rows under the Comptroller).
3. Push, so the nightly run reads Comptroller library pages 2-3.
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

## History

- 2026-10-14 — ct_trs's "FY2026 CAFR" was its actuarial valuation; fixed.
- 2026-10-12 — Catch-up after the month-long cron outage: 76 FY2025 CAFRs, Q3 quarterly published;
  September monthly skipped by choice. Open: `upsert_plan` only inserts, so registry fixes miss the DB.
- 2026-10-11 — Every cron but weekly-watch had stopped since 13 Sep (preflight ran before the API key was
  set); fixed, and 74 plans given a curated FY2025 CAFR URL (`cafr_url_by_year`). Neon `plans.fiscal_year_end`
  still 06-30 for 24 plans whose JSON was corrected; `upsert_plan` only inserts.
