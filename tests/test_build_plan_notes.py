"""The build_plan_notes command: pricing dry run, spend guard, outcomes."""
from datetime import date
from decimal import Decimal

import pytest

from scripts.build_plan_notes import main
from tests.yearnotes_helpers import doc, plans
from yearnotes import compose as compose_mod
from yearnotes import facts

LONG = "The Board approved the hiring of Jane Doe as Chief Investment Officer. " * 20
DATE = ["--date", "2026-12-09"]


@pytest.fixture()
def seeded(session):
    plans(session, "nystrs", "fdny_pension")
    return doc(session, "nystrs", "minutes.pdf", doc_type="minutes",
               meeting=date(2026, 7, 29), text=LONG, pages=10)


def _no_client(monkeypatch):
    def boom():
        raise AssertionError("client built")
    monkeypatch.setattr("summarizer._get_client", boom)


def test_without_approve_nothing_is_built(seeded, monkeypatch, tmp_path, capsys):
    _no_client(monkeypatch)
    assert main(["nystrs", "--out", str(tmp_path / "out"), *DATE]) == 0
    out = capsys.readouterr().out
    assert "Nothing spent" in out and "awaiting a fact read: 1" in out
    assert not (tmp_path / "out").exists()
    assert facts.pending(seeded._sa_instance_state.session, [seeded]) == [seeded]


def test_unknown_plan_exits_2(seeded, capsys):
    assert main(["nystrs", "nosuchplan"]) == 2
    assert "nosuchplan" in capsys.readouterr().out


def test_approved_mock_run_writes_a_note_per_plan(seeded, tmp_path, monkeypatch, capsys):
    _no_client(monkeypatch)                      # mock mode needs no client at all
    out_dir = tmp_path / "out"
    assert main(["nystrs", "fdny_pension", "--approve", "--out", str(out_dir), *DATE]) == 0
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "fdny_pension_2026-12-09.md", "fdny_pension_2026-12-09.pdf",
        "nystrs_2026-12-09.md", "nystrs_2026-12-09.pdf"]
    note = (out_dir / "nystrs_2026-12-09.md").read_text(encoding="utf-8")
    assert "## Other key developments" in note and "minutes.pdf" in note
    assert capsys.readouterr().out.count("written ") == 2


def test_estimate_over_budget_spends_nothing(seeded, tmp_path, capsys):
    out_dir = tmp_path / "out"
    assert main(["nystrs", "--approve", "--budget", "0.01", "--out", str(out_dir), *DATE]) == 1
    assert not out_dir.exists()
    assert "over the budget" in capsys.readouterr().out
    assert facts.pending(seeded._sa_instance_state.session, [seeded]) == [seeded]


def test_plan_with_unread_documents_gets_no_note(seeded, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(facts, "read_pending", lambda session, client, docs, budget, spent=Decimal(0): {
        "read": 0, "skipped_short": 0, "dropped_quotes": 0, "spent": Decimal(0),
        "unread": [d.id for d in docs], "errors": []})
    out_dir = tmp_path / "out"
    assert main(["nystrs", "--approve", "--out", str(out_dir), *DATE]) == 1
    assert not out_dir.exists()
    assert "nystrs: not written: 1 document unread" in capsys.readouterr().out


def test_refused_note_is_not_saved_and_exits_1(seeded, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(compose_mod, "write_sections",
                        lambda c, d, feedback=None: ({"other": "It returned 99.9%."}, Decimal(0)))
    out_dir = tmp_path / "out"
    assert main(["nystrs", "fdny_pension", "--approve", "--out", str(out_dir), *DATE]) == 1
    # The empty plan needs no writer, so it is still written; the refused one is not.
    assert sorted(p.name for p in out_dir.iterdir()) == [
        "fdny_pension_2026-12-09.md", "fdny_pension_2026-12-09.pdf", "rejected"]
    out = capsys.readouterr().out
    assert "nystrs: not written" in out and "99.9%" in out


def test_bad_date_exits_2(seeded):
    with pytest.raises(SystemExit) as exc:
        main(["nystrs", "--date", "yesterday"])
    assert exc.value.code == 2


# --- --refresh ---------------------------------------------------------------

from yearnotes import refresh as refresh_mod  # noqa: E402


@pytest.fixture()
def fake_refresh(monkeypatch):
    calls = {"fetch": [], "paid": []}
    monkeypatch.setattr(refresh_mod, "fetch_and_extract",
                        lambda ids, plan_ids: calls["fetch"].append((ids, plan_ids)))

    def paid(session, ids, plan_ids, budget):
        calls["paid"].append((ids, plan_ids, budget))
        return {"estimate": Decimal("0.50"), "shape_changed": True}
    monkeypatch.setattr(refresh_mod, "run_paid", paid)
    monkeypatch.setattr(refresh_mod, "waiting", lambda session, ids, plan_ids: {
        "unsummarised": [1, 2], "unread_reports": [3], "cafrs": ["nystrs"],
        "estimate": Decimal("0.50")})
    return calls


def test_refresh_without_approve_runs_only_the_free_step(seeded, fake_refresh, tmp_path, capsys):
    assert main(["nystrs", "fdny_pension", "--refresh", "--out", str(tmp_path / "out"), *DATE]) == 0
    assert fake_refresh["fetch"] == [(["nystrs", "nycrs_comptroller"], ["nystrs", "fdny_pension"])]
    assert fake_refresh["paid"] == []
    out = capsys.readouterr().out
    assert "to summarise: 2" in out and "Refresh estimate $0.50" in out
    assert "Nothing spent" in out and not (tmp_path / "out").exists()


def test_approved_refresh_runs_before_the_notes_and_shares_the_budget(
        seeded, fake_refresh, tmp_path, capsys):
    assert main(["nystrs", "--refresh", "--approve", "--budget", "3", "--out",
                 str(tmp_path / "out"), *DATE]) == 0
    assert fake_refresh["paid"] == [(["nystrs"], ["nystrs"], Decimal("3"))]
    out = capsys.readouterr().out
    assert "restart the Render service" in out
    assert (tmp_path / "out" / "nystrs_2026-12-09.md").exists()


def test_refresh_over_budget_stops_the_run(seeded, fake_refresh, tmp_path, monkeypatch, capsys):
    def refuse(session, ids, plan_ids, budget):
        raise refresh_mod.BudgetExceeded("refresh is estimated at $0.50, over the $0.10 budget")
    monkeypatch.setattr(refresh_mod, "run_paid", refuse)
    assert main(["nystrs", "--refresh", "--approve", "--budget", "0.10", "--out",
                 str(tmp_path / "out"), *DATE]) == 1
    assert "over the $0.10 budget" in capsys.readouterr().out
    assert not (tmp_path / "out").exists()


def test_without_refresh_flag_nothing_is_fetched(seeded, fake_refresh, tmp_path):
    main(["nystrs", "--out", str(tmp_path / "out"), *DATE])
    assert fake_refresh["fetch"] == []


def test_a_refused_draft_is_kept_for_inspection_outside_the_notes(seeded, tmp_path, monkeypatch, capsys):
    """Four notes were refused in one run and there was no way to see why."""
    monkeypatch.setattr(compose_mod, "write_sections",
                        lambda c, d, feedback=None: ({"other": "It returned 99.9%."}, Decimal(0)))
    main(["nystrs", "--approve", "--out", str(tmp_path), *DATE])
    draft = tmp_path / "rejected" / "nystrs_2026-12-09.txt"
    assert not (tmp_path / "nystrs_2026-12-09.md").exists()
    text = draft.read_text(encoding="utf-8")
    assert "99.9%" in text and "not in the dossier" in text
