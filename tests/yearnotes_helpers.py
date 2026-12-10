"""Seeding helpers shared by the year-note tests."""
from datetime import date, datetime, timezone

from database import Document, Plan

RUN = date(2026, 12, 9)
START = date(2025, 12, 9)
POLICE_REPORT = "Monthly-Performance-Review-Material_09-2026-POLICE.pdf"
FIRE_REPORT = "Monthly-Performance-Review-Material_09-2026-FIRE.pdf"
POLICE_PACK = "06.01.2026-NYC-Police-Pension-Fund-Investment-Meeting-Agenda-Package-Public.pdf"
FIRE_PACK = "06.02.2026-NYC-Fire-Pension-Fund-Investment-Meeting-Agenda-Package-Public.pdf"

_PLANS = {
    "nystrs": "New York State Teachers' Retirement System",
    "nycers": "New York City Employees' Retirement System",
    "nycppf": "New York City Police Pension Fund",
    "fdny_pension": "New York City Fire Department Pension Fund",
    "nycrs_comptroller": "New York City Retirement Systems (Comptroller)",
}
_ABBR = {"nystrs": "NYSTRS", "nycers": "NYCERS", "nycppf": "NYCPPF",
         "fdny_pension": "FDNY Pension", "nycrs_comptroller": "NYC Retirement"}
_seq = [0]


def dt(d):
    return datetime(d.year, d.month, d.day, tzinfo=timezone.utc) if d else None


def plans(session, *ids):
    for pid in ids or _PLANS:
        if session.get(Plan, pid) is None:
            session.add(Plan(id=pid, name=_PLANS[pid], abbreviation=_ABBR[pid],
                             state="NY", aum_billions=1.0))
    session.commit()


def doc(session, plan_id, filename, doc_type="agenda", meeting=None,
        downloaded=None, text=None, pages=None):
    plans(session, plan_id)
    _seq[0] += 1
    d = Document(plan_id=plan_id, filename=filename, doc_type=doc_type,
                 url=f"https://example.org/{_seq[0]}/{filename}",
                 meeting_date=dt(meeting), downloaded_at=dt(downloaded),
                 extracted_text=text, page_count=pages,
                 extraction_status="done" if text else "pending")
    session.add(d)
    session.commit()
    return d
