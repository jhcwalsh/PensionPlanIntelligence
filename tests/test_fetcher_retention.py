"""The fetcher stores each PDF as it lands.

Storing at fetch time is the whole point: the window between "file exists on
the runner" and "runner is destroyed" is the only moment the bytes are
freely available. Anything later is a re-download that may 404.
"""
from __future__ import annotations

import pathlib

import fetcher
import pdf_store
from database import Document, Plan, get_session


def test_fetcher_stores_downloaded_pdf(tmp_db, tmp_path, monkeypatch):
    pdf = tmp_path / "board.pdf"
    pdf.write_bytes(b"%PDF-1.4 fetched")

    calls = []

    def fake_store(session, document, path, cfg=None):
        calls.append((document.url, pathlib.Path(path).name))
        document.content_sha256 = "f" * 64
        session.commit()
        return "f" * 64

    monkeypatch.setattr(pdf_store, "store_document", fake_store)
    monkeypatch.setattr(fetcher, "download_document",
                        lambda url, d, f: (pdf, pdf.stat().st_size))
    monkeypatch.setattr(fetcher, "discover_document_links", lambda p: [
        {"url": "https://x/board.pdf", "filename": "board.pdf",
         "doc_type": "board_pack", "meeting_date": None},
    ])
    monkeypatch.setattr(fetcher, "load_plans", lambda: [
        {"id": "p1", "abbreviation": "P1", "name": "Plan One"},
    ])

    session = get_session()
    session.add(Plan(id="p1", name="Plan One", abbreviation="P1", state="CA"))
    session.commit()
    session.close()

    fetcher.run_fetcher()

    assert calls == [("https://x/board.pdf", "board.pdf")]
    session = get_session()
    try:
        doc = session.query(Document).filter_by(url="https://x/board.pdf").one()
        assert doc.content_sha256 == "f" * 64
    finally:
        session.close()


def test_fetcher_continues_when_retention_fails(tmp_db, tmp_path, monkeypatch):
    """Retention is additive. A failed upload must still leave a usable
    document row -- otherwise an R2 outage silently costs a day's fetch."""
    pdf = tmp_path / "board.pdf"
    pdf.write_bytes(b"%PDF-1.4 fetched")

    monkeypatch.setattr(pdf_store, "store_document",
                        lambda *a, **k: None)     # simulates failure
    monkeypatch.setattr(fetcher, "download_document",
                        lambda url, d, f: (pdf, pdf.stat().st_size))
    monkeypatch.setattr(fetcher, "discover_document_links", lambda p: [
        {"url": "https://x/board.pdf", "filename": "board.pdf",
         "doc_type": "board_pack", "meeting_date": None},
    ])
    monkeypatch.setattr(fetcher, "load_plans", lambda: [
        {"id": "p1", "abbreviation": "P1", "name": "Plan One"},
    ])

    session = get_session()
    session.add(Plan(id="p1", name="Plan One", abbreviation="P1", state="CA"))
    session.commit()
    session.close()

    fetcher.run_fetcher()

    session = get_session()
    try:
        doc = session.query(Document).filter_by(url="https://x/board.pdf").one()
        assert doc.content_sha256 is None
        assert doc.extraction_status == "pending"   # still extractable
    finally:
        session.close()


def test_fetcher_survives_real_store_document_failure(tmp_db, tmp_path, monkeypatch):
    """The invariant that makes retention safe: the fetcher commits each
    document row BEFORE calling store_document, so a real
    session.rollback() inside store_document -- triggered by a genuine
    upload failure -- has nothing left in the transaction to discard. The
    document's insert is already durable by the time retention is even
    attempted.

    Unlike test_fetcher_continues_when_retention_fails above, this does not
    stub pdf_store.store_document out. It runs the real function, on the
    real session the fetcher used, and forces the failure inside R2's put()
    (the same seam Task 4's own failure test uses) so the real rollback
    path actually executes. This exists so a future edit that reorders the
    commit and the retention call -- in either fetcher.py or
    pdf_store.store_document -- cannot silently turn "an R2 outage costs a
    day of retention" into "an R2 outage costs a day of documents."
    """
    pdf = tmp_path / "board.pdf"
    pdf.write_bytes(b"%PDF-1.4 fetched")

    # Give store_document a config that passes its "R2 configured?" check,
    # so it reaches the real upload path instead of short-circuiting.
    monkeypatch.setenv("R2_ACCOUNT_ID", "acct")
    monkeypatch.setenv("R2_ACCESS_KEY_ID", "key")
    monkeypatch.setenv("R2_SECRET_ACCESS_KEY", "secret")
    monkeypatch.setenv("R2_BUCKET", "pension-documents")

    def explode(*a, **k):
        raise RuntimeError("R2 is down")

    monkeypatch.setattr(pdf_store, "put", explode)

    monkeypatch.setattr(fetcher, "download_document",
                        lambda url, d, f: (pdf, pdf.stat().st_size))
    monkeypatch.setattr(fetcher, "discover_document_links", lambda p: [
        {"url": "https://x/board.pdf", "filename": "board.pdf",
         "doc_type": "board_pack", "meeting_date": None},
    ])
    monkeypatch.setattr(fetcher, "load_plans", lambda: [
        {"id": "p1", "abbreviation": "P1", "name": "Plan One"},
    ])

    session = get_session()
    session.add(Plan(id="p1", name="Plan One", abbreviation="P1", state="CA"))
    session.commit()
    session.close()

    fetcher.run_fetcher()   # must not raise even though store_document
                            # hits a real exception and a real rollback

    session = get_session()
    try:
        doc = session.query(Document).filter_by(url="https://x/board.pdf").one()
        assert doc.extraction_status == "pending"   # row survives the rollback
        assert doc.content_sha256 is None            # retention genuinely failed
    finally:
        session.close()


def test_date_filter_runs_before_the_per_plan_cap(tmp_db, tmp_path, monkeypatch):
    """A page listing old documents first must not spend the cap on them.
    PSPRS lists 456 links, years of history ahead of this year's packets."""
    from datetime import datetime

    pdf = tmp_path / "x.pdf"
    pdf.write_bytes(b"%PDF-1.4")
    downloaded = []
    monkeypatch.setattr(pdf_store, "store_document", lambda *a, **k: None)
    monkeypatch.setattr(fetcher, "download_document",
                        lambda url, d, f: (downloaded.append(url), (pdf, 8))[1])
    old = [{"url": f"https://x/old{i}.pdf", "filename": f"old{i}.pdf",
            "doc_type": "agenda", "meeting_date": datetime(2024, 1, 1)} for i in range(5)]
    new = [{"url": "https://x/new.pdf", "filename": "new.pdf",
            "doc_type": "agenda", "meeting_date": datetime(2026, 3, 1)}]
    monkeypatch.setattr(fetcher, "discover_document_links", lambda p: old + new)
    monkeypatch.setattr(fetcher, "load_plans", lambda: [
        {"id": "p1", "abbreviation": "P1", "name": "Plan One"},
    ])

    fetcher.run_fetcher(max_docs_per_plan=3)

    assert downloaded == ["https://x/new.pdf"]


def test_exclude_url_pattern_drops_matching_links(monkeypatch):
    from bs4 import BeautifulSoup

    html = ('<a href="/2026-02-19-BOT-Meeting-Notice.pdf">notice</a>'
            '<a href="/2026-02-19-BOT-Meeting-Agenda.pdf">agenda</a>')
    monkeypatch.setattr(fetcher, "fetch_page",
                        lambda plan, url=None: BeautifulSoup(html, "html.parser"))
    plan = {"id": "p1", "abbreviation": "P1", "materials_url": "https://x/board/",
            "investment_only": False, "exclude_url_pattern": "Meeting-Notice"}

    urls = [d["url"] for d in fetcher.discover_document_links(plan)]

    assert urls == ["https://x/2026-02-19-BOT-Meeting-Agenda.pdf"]


def test_cap_counts_new_documents_not_links_already_stored(tmp_db, tmp_path, monkeypatch):
    """Once the first `cap` links are stored, the next run must reach the rest."""
    pdf = tmp_path / "x.pdf"
    pdf.write_bytes(b"%PDF-1.4")
    downloaded = []
    monkeypatch.setattr(pdf_store, "store_document", lambda *a, **k: None)
    monkeypatch.setattr(fetcher, "download_document",
                        lambda url, d, f: (downloaded.append(url), (pdf, 8))[1])
    links = [{"url": f"https://x/{i}.pdf", "filename": f"{i}.pdf",
              "doc_type": "agenda", "meeting_date": None} for i in range(5)]
    monkeypatch.setattr(fetcher, "discover_document_links", lambda p: links)
    monkeypatch.setattr(fetcher, "load_plans", lambda: [
        {"id": "p1", "abbreviation": "P1", "name": "Plan One"},
    ])

    fetcher.run_fetcher(max_docs_per_plan=2)
    fetcher.run_fetcher(max_docs_per_plan=2)

    assert downloaded == [f"https://x/{i}.pdf" for i in range(4)]


def test_two_documents_with_one_filename_get_separate_files(tmp_db, tmp_path, monkeypatch):
    """download_document hands back a file already on disk under the same name,
    so BCERS's /uploads/2026/04/Open-Agenda.pdf and /uploads/2026/05/Open-Agenda.pdf
    would both be stored with the April file's bytes."""
    names = []

    def fake_download(url, d, f):
        names.append(f)
        pdf = tmp_path / f
        pdf.write_bytes(b"%PDF-1.4 " + url.encode())
        return pdf, pdf.stat().st_size

    monkeypatch.setattr(fetcher, "DOWNLOADS_DIR", tmp_path / "downloads")
    monkeypatch.setattr(pdf_store, "store_document", lambda *a, **k: None)
    monkeypatch.setattr(fetcher, "download_document", fake_download)
    monkeypatch.setattr(fetcher, "discover_document_links", lambda p: [
        {"url": f"https://x/uploads/2026/0{m}/Open-Agenda.pdf", "filename": "Open-Agenda.pdf",
         "doc_type": "agenda", "meeting_date": None} for m in (4, 5)])
    monkeypatch.setattr(fetcher, "load_plans", lambda: [
        {"id": "p1", "abbreviation": "P1", "name": "Plan One"}])

    fetcher.run_fetcher()

    assert names[0] == "Open-Agenda.pdf"
    assert len(set(names)) == 2 and names[1].startswith("Open-Agenda-")
