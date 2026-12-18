"""Write the corpus-wide year review: returns, commitments and the year's decisions.

    python -m scripts.build_year_review                      # price it, spend nothing
    python -m scripts.build_year_review --approve --budget 45
    python -m scripts.build_year_review --approve --skip-reads   # write from what is already read

Covers the 12 months to the run date, the same window as the plan year notes,
so the two share their fact reads. It sits beside the January annual briefing
(``insights/annual.py``), which is prose synthesised from the monthlies; this
one is statistics from the tables plus facts read from minutes. Design:
docs/superpowers/specs/2026-12-12-year-review-design.md.

**Without ``--approve`` no paid call is reachable.** Two things cost money:

1. The fact reads: every plan's minutes (or all its board documents, where it
   publishes no minutes) read once by Haiku as Message Batches, at half
   price. They are cached, and the plan year notes use the same cache.
2. One Sonnet shortlist of those facts and one Opus write, about $3.

``--budget`` is a hard ceiling. The reads stop before the document that
would pass it, and the review is then written from what was read: unlike a
plan note it is not held back by an unread document, and says how many there
were. Output is ``plan_notes/year_review_<date>.md`` and ``.pdf``.
"""
from __future__ import annotations

import argparse
import os
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path

import database
from insights.render import markdown_to_pdf_bytes
from yearnotes import facts, output, sources
from yearreview import charts, compose, data

COMPOSE_ESTIMATE = Decimal("3.00")
RETRY_LIMIT = 50            # failed reads retried one call at a time, at the full rate
STATE = Path("tmp") / "year_review_fact_batches.json"


def _date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a date (YYYY-MM-DD): {value}")


def _parser() -> argparse.ArgumentParser:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--approve", action="store_true",
                    help="actually spend. Without this, no paid call is reachable.")
    ap.add_argument("--budget", type=Decimal, default=Decimal("45.00"),
                    help="hard ceiling in USD (default 45.00)")
    ap.add_argument("--date", type=_date, default=None,
                    help="run date, YYYY-MM-DD (default today)")
    ap.add_argument("--out", type=Path, default=output.OUT_DIR)
    ap.add_argument("--skip-reads", action="store_true",
                    help="write from the facts already read; submit no new reads")
    return ap


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    run_date = args.date or date.today()
    mock = os.environ.get("LLM_MODE") == "mock"

    database.init_db()
    session = database.get_session()
    try:
        start, end = sources.window(run_date)
        docs_by_plan = data.plan_documents(session, start, end)
        todo = [d for docs in docs_by_plan.values() for d in facts.pending(session, docs)]
        reads = Decimal(0) if args.skip_reads else facts.estimate(todo) / 2
        print(f"Plans: {len(docs_by_plan)}, board documents in window: "
              f"{sum(len(d) for d in docs_by_plan.values())}, awaiting a fact read: {len(todo)}")
        print(f"Estimate: fact reads ${reads:.2f} (batch rate), shortlist and write "
              f"${COMPOSE_ESTIMATE:.2f}; budget ${args.budget:.2f}")
        if not args.approve:
            print("Nothing spent. Re-run with --approve to build the review.")
            return 0
        if COMPOSE_ESTIMATE > args.budget:
            print("The budget does not cover the write, so nothing was done.")
            return 1

        client = None
        if not mock:
            from scripts import preflight_credit
            code = preflight_credit.check(job="build_year_review")
            if code:
                return code
            import summarizer
            client = summarizer._get_client()

        spent = Decimal(0)
        if not args.skip_reads and todo:
            # The write is paid for out of the same budget, so the reads stop short of it.
            ceiling = args.budget - COMPOSE_ESTIMATE
            got = facts.read_pending_batch(session, client, todo, ceiling, state_path=STATE)
            spent += got["spent"]
            print(f"Fact reads: {got['read']} documents read, {got['skipped_short']} too short, "
                  f"{len(got['failed'])} failed, {len(got['unread'])} left for want of budget; "
                  f"${got['spent']:.2f}")
            if len(got["failed"]) > RETRY_LIMIT:
                print(f"{len(got['failed'])} documents failed, too many to retry at the full "
                      f"rate; they stay pending for the next run.")
            elif got["failed"] and not mock:
                # A garbled answer is usually fine on a second asking; at the
                # full rate, but only for the handful that failed.
                failed = set(got["failed"])
                again = session.query(database.Document).filter(
                    database.Document.id.in_(failed)).all()
                retry = facts.read_each(session, client, again, ceiling, spent)
                spent += retry["spent"]
                print(f"Retried {len(failed)}: {retry['read']} read; ${retry['spent']:.2f}")
            docs_by_plan = data.plan_documents(session, start, end)   # the commits expired them

        dossier = data.build(session, run_date, docs_by_plan)
        result = compose.compose(client, dossier, run_date)
        spent += result.cost
        for section, bad in result.dropped.items():
            print(f"Section left out, failed the number check twice: {section}: {', '.join(bad)}")

        out_dir = Path(args.out)
        out_dir.mkdir(parents=True, exist_ok=True)
        stem = f"year_review_{run_date.isoformat()}"
        md_path, pdf_path = out_dir / f"{stem}.md", out_dir / f"{stem}.pdf"
        md_path.write_text(result.markdown, encoding="utf-8", newline="\n")
        body = result.markdown.split("\n", 3)[-1]           # the PDF sets its own title
        pdf_path.write_bytes(markdown_to_pdf_bytes(
            compose.title(dossier), f"{run_date.day} {run_date:%B %Y}", body,
            figures=charts.build(dossier)))
        print(f"Written {md_path} and {pdf_path.name}")
        print(f"Spent ${spent:.2f}")
        return 1 if result.dropped else 0
    finally:
        session.close()


if __name__ == "__main__":
    sys.exit(main())
