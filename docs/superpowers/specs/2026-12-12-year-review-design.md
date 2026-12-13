# Corpus year review and cheaper fact reads

Date: 2026-12-12. Asked for by James after the four New York year notes.

## What was decided

1. **Fact reads go minutes-first, de-duplicated and batched.** Reading every
   board document for all plans priced at about $190. Now: a byte-identical
   copy is read once; a plan with minutes in three or more months is read from
   its minutes alone, a plan without is read in full; and the reads go as
   Message Batches at half price. Dry run on 2026-12-12: 3,220 documents,
   $32.81.
2. **A corpus-wide year review sits beside the January annual briefing**, not
   in place of it. The briefing is prose from the monthlies. The review is
   statistics from the tables plus facts read from minutes.
3. **One scheduled run on 2026-12-14** pays for both: the reads, then the
   review. Budget $45, a hard ceiling.

## The review's template

| Section | Source | Written by |
|---|---|---|
| The year in brief | sections below | Opus |
| Total-fund returns, per year-end, with 3/5/10-year medians | `plan_asset_class_horizon` | table by code, prose by Opus |
| Returns by asset class, per year-end | `plan_asset_class_horizon` | table by code, prose by Opus |
| Private-market commitments: class, quarter, managers, shared funds, largest | `fund_commitments` | table by code, prose by Opus |
| Policy and allocation changes | fact reads, `ips` | Opus |
| People | fact reads, `staffing` | Opus |
| Funding, assumptions and governance | fact reads, `other` | Opus |
| What to watch | the three above | Opus |
| Method and coverage | counts | code |

## Rules

- Year-ends are never pooled: each quarter-end is its own group.
- A statistic needs 10 plans or it is not shown or quoted.
- Medians and quartiles only. No best or worst plan: the ends of each list
  are where the mislabels are (a 73% private-equity year was in the data).
- A commitment counts only if a fund is named. A row with no fund is often a
  programme total ("CalPERS Staff", $12.9bn).
- Each section's prose passes the plan notes' number check. One retry; a
  section that fails twice is left out and the run exits 1. Tables stand
  regardless.
- An unread document does not hold the review back; the method note says how
  many there were.

## Not done

- No email, no `notes/` file, nothing public. Output is `plan_notes/`.
- The asset-class mapping gaps and missing FY2026 annual reports that keep
  plans out of the full tier are untouched.
- No designed PDF: the review uses the briefing renderer.
