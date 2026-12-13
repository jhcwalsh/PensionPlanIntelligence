"""Write a one-page "year in review" note for each plan named.

    python -m scripts.build_plan_notes nystrs nycers            # price it, spend nothing
    python -m scripts.build_plan_notes nystrs nycers --approve --budget 5
    python -m scripts.build_plan_notes nystrs nycers --refresh      # fetch first; still spends nothing

Each note covers the 12 months to the run date: performance, new private-
market and hedge fund investments, IPS changes, staffing, other developments.
At most 500 words, every figure checked against the source data. Design:
docs/superpowers/specs/2026-12-09-plan-year-notes-design.md.

**Without ``--approve`` no paid call is reachable.** The run prints what each
plan would draw on and what it would cost, and stops. ``--budget`` is a hard
ceiling in dollars: the run is refused if the estimate is over it, and the
fact reads stop before the document that would pass it.

A plan gets no note, and the run exits 1, when any of its documents is still
unread (budget, or a read that failed) or when the note fails the number
check twice. A note that is only too long, twice, has closing sentences cut
by code until it fits, and the run says so. A partial or unchecked note is
never saved.

``--refresh`` first brings the plans' inputs up to date (yearnotes/refresh.py).
Fetching and text extraction are free and always run; summarising and the
other paid steps run only with ``--approve``, and count against the same
budget by their estimate.

Documents are read as one Message Batch at half price (``--sync`` reads them
one call at a time instead), and only a plan's minutes are read where it has
minutes for three months or more (``facts.reading_list``).

Notes go to ``plan_notes/``, which the app does not serve.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import database
from database import Plan
from yearnotes import compose, dossier, facts, output, refresh, sources

COMPOSE_ESTIMATE = Decimal("0.15")      # one Sonnet note, with room for a retry
BATCH_STATE = Path("tmp") / "plan_note_fact_batches.json"


def _date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a date (YYYY-MM-DD): {value}")


def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("plan_ids", nargs="+", help="plan ids, e.g. nystrs nycers")
    ap.add_argument("--approve", action="store_true",
                    help="actually spend. Without this, no paid call is reachable.")
    ap.add_argument("--budget", type=Decimal, default=Decimal("5.00"),
                    help="hard ceiling in USD (default 5.00)")
    ap.add_argument("--date", type=_date, default=None,
                    help="run date, YYYY-MM-DD (default today); the note covers the 12 months to it")
    ap.add_argument("--out", type=Path, default=output.OUT_DIR,
                    help="folder for the notes (default plan_notes)")
    ap.add_argument("--render", action="store_true",
                    help="rebuild each PDF from its saved note; no model calls, nothing spent")
    ap.add_argument("--sync", action="store_true",
                    help="read documents one call at a time at the full rate, not as a "
                         "half-price batch")
    ap.add_argument("--refresh", action="store_true",
                    help="first bring these plans' inputs up to date")
    return ap


def _plural(n: int, word: str) -> str:
    return f"{n} {word}" if n == 1 else f"{n} {word}s"


def _survey(session, plan_id: str, run_date: date) -> dict:
    start, end = sources.window(run_date)
    sset = sources.source_documents(session, plan_id, start, end)
    board = [d for d in sset.docs if sources.is_board_material(d)]
    todo = facts.pending(session, board)
    return {"sset": sset, "board": board, "todo": todo,
            "estimate": facts.estimate(todo) + COMPOSE_ESTIMATE}


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    run_date = args.date or date.today()
    mock = os.environ.get("LLM_MODE") == "mock"

    database.init_db()
    session = database.get_session()
    try:
        unknown = [p for p in args.plan_ids if session.get(Plan, p) is None]
        if unknown:
            print(f"Unknown plan id: {', '.join(unknown)}")
            return 2

        if args.render:
            missing = 0
            for plan_id in args.plan_ids:
                md_path = Path(args.out) / f"{plan_id}_{run_date.isoformat()}.md"
                if not md_path.exists():
                    print(f"{plan_id}: no saved note at {md_path}")
                    missing += 1
                    continue
                markdown = md_path.read_text(encoding="utf-8")
                d = dossier.build_dossier(session, plan_id, run_date)
                _, pdf_path = output.save(plan_id, run_date, compose.title(d), markdown, args.out,
                                          dossier=d, texts=compose.sections_from_markdown(markdown))
                print(f"{plan_id}: rendered {pdf_path}")
            return 1 if missing else 0

        fetch_ids: list[str] = []
        if args.refresh:
            fetch_ids = refresh.refresh_ids(args.plan_ids)
            print(f"Refresh: fetching {', '.join(fetch_ids)}")
            refresh.fetch_and_extract(fetch_ids, args.plan_ids)
            work = refresh.waiting(session, fetch_ids, args.plan_ids)
            print(f"Refresh: to summarise: {len(work['unsummarised'])}, "
                  f"performance reports to read: {len(work['unread_reports'])}, "
                  f"annual reports to extract: {len(work['cafrs'])}")
            print(f"Refresh estimate ${work['estimate']:.2f}")

        def survey_all() -> tuple[dict, Decimal]:
            found = {p: _survey(session, p, run_date) for p in args.plan_ids}
            for plan_id, s in found.items():
                print(f"{plan_id}: documents in window: {len(s['sset'].docs)}, "
                      f"board documents: {len(s['board'])}, "
                      f"unplaced Comptroller documents: {len(s['sset'].unplaced)}, "
                      f"awaiting a fact read: {len(s['todo'])}, "
                      f"estimate ${s['estimate']:.2f}")
            return found, sum((s["estimate"] for s in found.values()), Decimal(0))

        if not args.approve:
            _, total = survey_all()
            print(f"Estimated total for the notes ${total:.2f}; budget ${args.budget:.2f}")
            if args.refresh:
                print("These figures will change once the refresh has been run with --approve.")
            print("Nothing spent. Re-run with --approve to build the notes.")
            return 0

        spent = Decimal(0)
        if args.refresh:
            try:
                done = refresh.run_paid(session, fetch_ids, args.plan_ids, args.budget)
            except refresh.BudgetExceeded as exc:
                print(f"Nothing spent: {exc}.")
                return 1
            spent += done["estimate"]
            print(f"Refresh done (estimated ${done['estimate']:.2f}).")
            if done["shape_changed"]:
                print("plan_asset_class_horizon shape changed: restart the Render service.")
            session.expire_all()

        surveys, total = survey_all()
        print(f"Estimated total for the notes ${total:.2f}; "
              f"budget ${args.budget:.2f}, of which ${spent:.2f} is used")
        if spent + total > args.budget:
            print(f"The estimate is over the budget, so no notes were built. "
                  f"Raise --budget to at least {spent + total:.2f}.")
            return 1

        client = None
        if not mock:
            from scripts import preflight_credit
            code = preflight_credit.check(job="build_plan_notes")
            if code:
                return code
            import summarizer
            client = summarizer._get_client()

        if not args.sync:
            # Every plan's pending documents in one go, at the batch rate. What
            # a batch could not read is picked up by the per-plan read below.
            todo = [d for s in surveys.values() for d in s["todo"]]
            got = facts.read_pending_batch(session, client, todo, args.budget, spent,
                                           state_path=BATCH_STATE)
            spent += got["spent"]
            print(f"Batch: read {_plural(got['read'], 'document')}, "
                  f"{len(got['failed'])} failed; ${got['spent']:.2f}")

        outcomes: dict[str, str] = {}
        for plan_id, s in surveys.items():
            read = facts.read_pending(session, client, s["board"], args.budget, spent)
            spent += read["spent"]
            for err in read["errors"]:
                print(f"{plan_id}: {err}")
            print(f"{plan_id}: read {_plural(read['read'], 'document')}, "
                  f"skipped {read['skipped_short']} too short to read, "
                  f"dropped {_plural(read['dropped_quotes'], 'fact')} with no matching quote")

            left = facts.pending(session, s["board"])
            if left:
                outcomes[plan_id] = f"not written: {_plural(len(left), 'document')} unread"
                continue
            if spent + COMPOSE_ESTIMATE > args.budget:
                outcomes[plan_id] = "not written: budget reached before the note was composed"
                continue

            d = dossier.build_dossier(session, plan_id, run_date)
            result = compose.compose(client, d)
            spent += result.cost
            if result.markdown is None:
                outcomes[plan_id] = "not written: " + "; ".join(result.failures)
                output.save_rejected(plan_id, run_date, result.texts, result.failures, args.out)
                continue
            md_path, pdf_path = output.save(plan_id, run_date, compose.title(d),
                                            result.markdown, args.out,
                                            dossier=d, texts=result.texts)
            outcomes[plan_id] = f"written {md_path} and {pdf_path.name}"
            if result.trimmed:
                outcomes[plan_id] += (f" (ran long twice; {_plural(result.trimmed, 'closing sentence')}"
                                      " cut to fit)")

        for plan_id, outcome in outcomes.items():
            print(f"{plan_id}: {outcome}")
        print(f"Spent ${spent:.2f}")
        return 0 if all(o.startswith("written") for o in outcomes.values()) else 1
    finally:
        session.close()


if __name__ == "__main__":
    sys.exit(main())
