"""Bringing a plan's inputs up to date before its year note is built."""
from datetime import date
from decimal import Decimal

import pytest

from database import CafrExtract, DocumentSectionRead, DocumentSkip, Summary
from tests.yearnotes_helpers import FIRE_REPORT, POLICE_REPORT, doc, plans
from yearnotes import refresh
from yearnotes.refresh import BudgetExceeded, refresh_ids, run_paid, waiting

COMP = "nycrs_comptroller"
FOUR = ["nystrs", "nycers", "nycppf", "fdny_pension"]


def boom(*a, **kw):
    raise AssertionError("a paid step ran")


def test_refresh_ids_adds_the_comptroller_and_drops_plans_with_nothing_to_fetch():
    assert refresh_ids(FOUR) == ["nystrs", "nycers", "nycppf", "nycrs_comptroller"]
    assert refresh_ids(["nystrs"]) == ["nystrs"]
    assert refresh_ids(["fdny_pension"]) == ["nycrs_comptroller"]
    assert refresh_ids(["nycppf", "nycppf"]) == ["nycppf", "nycrs_comptroller"]


def test_waiting_counts_unsummarised_and_unread_reports(session):
    plans(session)
    todo = doc(session, "nystrs", "new.pdf", doc_type="minutes", text="x" * 600)
    done = doc(session, "nystrs", "done.pdf", doc_type="minutes", text="x" * 600)
    skipped = doc(session, "nystrs", "skip.pdf", doc_type="minutes", text="x" * 600)
    doc(session, "nystrs", "not-extracted.pdf", doc_type="minutes")
    doc(session, "nycers", "other-plan.pdf", doc_type="agenda", text="x" * 600)
    session.add(Summary(document_id=done.id))
    session.add(DocumentSkip(document_id=skipped.id, reason="refused"))
    unread = doc(session, COMP, POLICE_REPORT, doc_type="performance", text="x" * 600)
    read = doc(session, COMP, FIRE_REPORT, doc_type="performance", text="x" * 600)
    session.add_all([Summary(document_id=unread.id), Summary(document_id=read.id),
                     DocumentSectionRead(document_id=read.id, offset=0, returns_json="[]")])
    cafr_new = doc(session, "nystrs", "acfr-2026.pdf", doc_type="cafr", text="x" * 600)
    cafr_old = doc(session, "nystrs", "acfr-2025.pdf", doc_type="cafr", text="x" * 600)
    session.add_all([Summary(document_id=cafr_new.id), Summary(document_id=cafr_old.id),
                     CafrExtract(plan_id="nystrs", document_id=cafr_old.id, fiscal_year=2025)])
    session.commit()

    w = waiting(session, ["nystrs", COMP], ["nystrs", "nycppf"])
    assert w["unsummarised"] == [todo.id]
    assert w["unread_reports"] == [unread.id]
    assert w["cafrs"] == ["nystrs"]
    assert w["estimate"] > Decimal("0.08")


def test_nothing_waiting_costs_nothing(session):
    plans(session, "nystrs")
    w = waiting(session, ["nystrs"], ["nystrs"])
    assert w == {"unsummarised": [], "unread_reports": [], "cafrs": [], "estimate": Decimal(0)}


def test_run_paid_refuses_over_budget_before_starting(session, monkeypatch):
    plans(session, "nystrs")
    doc(session, "nystrs", "new.pdf", doc_type="minutes", text="x" * 600)
    monkeypatch.setattr("summarizer.run_summarizer", boom)
    monkeypatch.setattr(refresh.subprocess, "run", boom)
    with pytest.raises(BudgetExceeded):
        run_paid(session, ["nystrs"], ["nystrs"], Decimal("0.00"))


def test_run_paid_runs_only_the_steps_with_work(session, monkeypatch):
    plans(session, "nystrs")
    d = doc(session, "nystrs", "new.pdf", doc_type="minutes", text="x" * 600)
    summarised, commands = [], []
    monkeypatch.setattr("summarizer.run_summarizer",
                        lambda doc_ids=None, **kw: summarised.append(doc_ids))

    class Done:
        stdout = "built 5 rows\nshape changed: plan_asset_class_horizon\n"

    monkeypatch.setattr(refresh.subprocess, "run",
                        lambda cmd, **kw: commands.append(cmd[1:]) or Done())
    out = run_paid(session, ["nystrs"], ["nystrs"], Decimal("1"))
    assert summarised == [[d.id]]
    # No unread Comptroller reports and no new annual report: those steps are skipped.
    assert commands == [["-m", "scripts.build_performance_view"],
                        ["-m", "scripts.build_fund_commitments"]]
    assert out["estimate"] == Decimal("0.03") and out["shape_changed"] is True


def test_fetch_and_extract_never_summarises_or_ocrs(monkeypatch):
    calls = []
    monkeypatch.setattr("pipeline.run_pipeline", lambda **kw: calls.append(kw))
    monkeypatch.setattr(refresh.subprocess, "run", lambda cmd, **kw: calls.append(cmd[1:]))
    refresh.fetch_and_extract(["nystrs", COMP], ["nystrs", "nycppf"])
    assert calls[0]["plan_ids"] == ["nystrs", COMP]
    assert calls[0]["do_summarize"] is False and calls[0]["allow_ocr"] is False
    assert calls[1] == ["refresh_cafrs.py", "nystrs", "nycppf"]
