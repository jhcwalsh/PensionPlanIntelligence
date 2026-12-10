"""Discovery fixes for the eight largest plans that found zero links.

Found on 2026-09-10: 31 plans, including the largest funds tracked, had
had no download since the April backfill. Their listing pages rendered;
the fetcher discarded what it saw. Three causes, each pinned here.
"""
import json
import pathlib
from datetime import datetime

from bs4 import BeautifulSoup

import fetcher
from scripts import waf_blocked_ids

ROOT = pathlib.Path(__file__).resolve().parents[1]


def _plans():
    return {p["id"]: p for p in json.loads(
        (ROOT / "data" / "known_plans.json").read_text(encoding="utf-8"))}


# ---------------------------------------------------------------------------
# Dates. The YYYY-MM-DD pattern had three capture groups joined with spaces
# and a hyphenated strptime format, so it never matched anything: every
# "board-meeting-minutes-2026-07-29.pdf" in the corpus was undated unless its
# link text carried a spelled-out date.
# ---------------------------------------------------------------------------

def test_iso_date_in_a_filename_parses():
    assert fetcher.parse_date_from_text("board-meeting-minutes-2026-07-29.pdf") \
        == datetime(2026, 7, 29)
    assert fetcher.parse_date_from_text("2026_07_29_agenda.pdf") == datetime(2026, 7, 29)


def test_year_month_filename_parses_to_the_first_of_the_month():
    """OPERS: agenda-2026-01.pdf; IMRF names by year and committee."""
    assert fetcher.parse_date_from_text("agenda-2026-01.pdf") == datetime(2026, 1, 1)


def test_month_year_filename_parses():
    """NYSCRF: monthly reports named june-2026.pdf."""
    assert fetcher.parse_date_from_text("june-2026.pdf") == datetime(2026, 6, 1)
    assert fetcher.parse_date_from_text("Sep 2026 Investment Report") == datetime(2026, 9, 1)


def test_an_act_number_is_not_a_date():
    assert fetcher.parse_date_from_text("Act 2026-286 Return-to-Work") is None


def test_spelled_out_dates_still_parse():
    assert fetcher.parse_date_from_text("July 29, 2026 Board Meeting Minutes") \
        == datetime(2026, 7, 29)
    assert fetcher.parse_date_from_text("06/11/2026") == datetime(2026, 6, 11)


# ---------------------------------------------------------------------------
# Keyword filter opt-out for pages that are already a document list.
# ---------------------------------------------------------------------------

_MONTHLY = BeautifulSoup(
    '<a href="/files/common-retirement-fund/pdf/june-2026.pdf">June</a>'
    '<a href="/files/common-retirement-fund/pdf/may-2026.pdf">May</a>',
    "html.parser")


def test_links_without_a_relevant_keyword_are_dropped_by_default():
    assert fetcher.extract_doc_links(_MONTHLY, "https://www.osc.ny.gov/x",
                                     investment_only=False) == []


def test_keep_all_documents_keeps_them_and_dates_them():
    found = fetcher.extract_doc_links(_MONTHLY, "https://www.osc.ny.gov/x",
                                      investment_only=False, keep_all_documents=True)
    assert [d["meeting_date"] for d in found] == [datetime(2026, 6, 1), datetime(2026, 5, 1)]


# ---------------------------------------------------------------------------
# Registry: what each of the eight needed.
# ---------------------------------------------------------------------------

def test_nystrs_opers_imrf_opt_out_of_the_investment_filter():
    """Their pages carry board agendas and minutes; the investment-only
    filter (default on, off for 138 other plans) dropped every one. IMRF's
    investment-committee agendas were dropped too: the path contains
    board-of-trustees, which the exclusion list reads as a non-investment
    committee."""
    plans = _plans()
    for pid in ("nystrs", "opers", "imrf"):
        assert plans[pid].get("investment_only") is False, pid


def test_trs_il_and_trs_nyc_follow_their_year_sub_pages():
    plans = _plans()
    assert plans["il_trs"]["sub_page_pattern"] == r"trsil\.org/trustees/minutes/\d{4}"
    assert plans["trsnyc"]["materials_url"].endswith("/ourretirementboard/meetingsum")
    assert plans["trsnyc"]["sub_page_pattern"] == r"ourretirementboard/meetingsum/\d{4}$"
    for pid in ("il_trs", "trsnyc"):
        assert plans[pid]["max_sub_pages"] == 2, "only the current and prior year"


def test_nyscrf_reads_the_monthly_report_page():
    """A sole-trustee fund: no board packs exist. Its monthly performance and
    asset-allocation reports are the materials."""
    p = _plans()["nyscrf"]
    assert p["materials_url"].endswith("/financial-reporting-and-asset-allocation")
    assert p["keep_all_documents"] is True


def test_urs_is_residential_only_and_rsa_has_no_materials():
    """URS: the runner's browser gets an empty page where a residential one
    gets 136 links and the PDFs download, so the Mac mini's list. RSA: its
    board pages carry Vimeo recordings and nothing else; transcripts
    stopped in 2021."""
    assert "urs_ut" in waf_blocked_ids.materials_ids()
    assert "rsa_al" in waf_blocked_ids.all_blocked_materials_ids()
    assert "rsa_al" not in waf_blocked_ids.materials_ids()


# ---------------------------------------------------------------------------
# URS. The Mac mini's residential IP renders newsroom.urs.org/board-meetings
# fine, but the 155 current board documents on it are router links with no
# extension: /documents/byfilename/@Public Web Documents@...@09-09-2026Agenda
# @@application@pdf/. The fetcher rejected every one as not-a-document and
# kept only the 2013-2019 PEHP committee PDFs further down, all fetched in
# April, so URS looked current and was not.
# ---------------------------------------------------------------------------

_URS = ("https://www.urs.org/documents/byfilename/@Public%20Web%20Documents@URS"
        "@External@BoardMeetings@2026%20Board%20Meeting%20Documents"
        "@09-09-2026Agenda@@application@pdf/")


def test_urs_byfilename_router_links_are_documents():
    assert fetcher.is_doc_url(_URS, "Agenda")


def test_urs_byfilename_links_are_named_and_dated_by_their_own_segment():
    assert fetcher.make_filename(_URS, "Agenda") == "09-09-2026Agenda.pdf"
    assert fetcher.parse_date_from_text(_URS) == datetime(2026, 9, 9)


def test_hyphenated_us_dates_parse():
    """m-d-Y with hyphens, the other half of the slash pattern. NYSTRS names
    audit minutes this way; OPERS uses two-digit years."""
    assert fetcher.parse_date_from_text("audit-committee-meeting-minutes-12-10-2025.pdf") \
        == datetime(2025, 12, 10)
    assert fetcher.parse_date_from_text("BoardMeeting_7-31-24.pdf") == datetime(2024, 7, 31)


# ---------------------------------------------------------------------------
# Coverage repair, 2026-10-27. 21 plans found nothing; most had moved to a
# meeting platform whose links carry no file extension, or named files with
# a date shape the parser did not know.
# ---------------------------------------------------------------------------

def test_compact_and_two_digit_year_dates_parse():
    assert fetcher.parse_date_from_text("AGENDA-20261021-1.pdf") == datetime(2026, 10, 21)
    assert fetcher.parse_date_from_text("BoardMinutes06262026.pdf") == datetime(2026, 6, 26)
    assert fetcher.parse_date_from_text("26-10-14+BOR+Agenda_Web.pdf") == datetime(2026, 10, 14)
    assert fetcher.parse_date_from_text("2731_A_EXECUTIVE_COMMITTEE_26-10-20_Agenda.pdf") \
        == datetime(2026, 10, 20)
    assert fetcher.parse_date_from_text("agenda-march-10-2026-board-trustees-meeting.pdf") \
        == datetime(2026, 3, 10)


def test_new_date_shapes_do_not_change_what_already_parsed():
    assert fetcher.parse_date_from_text("BoardMeeting_7-31-24.pdf") == datetime(2024, 7, 31)
    assert fetcher.parse_date_from_text("Act 2026-286 Return-to-Work") is None
    # Long ids and cache-busters are not dates.
    assert fetcher.parse_date_from_text("x.pdf?lastModified=639281921270270000") is None
    assert fetcher.parse_date_from_text("11-18 Agenda.pdf?t=202610271148190") is None
    assert fetcher.parse_date_from_text("https://efiles.portlandoregon.gov/record/18127533/file/document") is None


def test_meeting_platform_links_are_documents():
    for url in (
        "https://fcera.community.diligentoneplatform.com/document/37376/?printPdf=true&lastModified=6392",
        "https://fairfaxcountyretirement.community.diligentoneplatform.com/document/55414?lastModified=6392",
        "https://efiles.portlandoregon.gov/record/18127533/file/document",
        "https://sdcera.granicus.com/AgendaViewer.php?view_id=2&clip_id=1163",
        "https://sdcera.granicus.com/MinutesViewer.php?view_id=2&clip_id=1163&doc_id=x",
        "https://public.onboardmeetings.com/Meeting/ZQyPM00%2FW/abc123/Agenda Document",
        "https://derp.org/april-2026/",
        "https://derp.org/april-2026_minutes/",
    ):
        assert fetcher.is_doc_url(url, ""), url


def test_generic_names_get_a_url_hash_so_documents_cannot_overwrite_each_other():
    """download_document reuses a file already on disk under the same name, so
    two different documents both called Agenda.pdf would share one file's text."""
    a = fetcher.make_filename("https://sdcera.granicus.com/AgendaViewer.php?view_id=2&clip_id=1", "Agenda")
    b = fetcher.make_filename("https://sdcera.granicus.com/AgendaViewer.php?view_id=2&clip_id=2", "Agenda")
    assert a != b and a.startswith("Agenda") and a.endswith(".pdf")
    c = fetcher.make_filename("https://efiles.portlandoregon.gov/record/18127533/file/document", "Agenda")
    d = fetcher.make_filename("https://efiles.portlandoregon.gov/record/18127534/file/document", "Agenda")
    assert c != d and "18127533" in c


def test_year_placeholder_is_filled_in_at_discovery(monkeypatch):
    seen = []
    def fake(plan, url=None):
        seen.append(url or plan["materials_url"])
        return BeautifulSoup("", "html.parser")
    monkeypatch.setattr(fetcher, "fetch_page", fake)
    plan = {"id": "x", "abbreviation": "X", "materials_url": "https://x.test/{year}",
            "extra_pages": ["https://x.test/agendas/{year}"], "sub_page_pattern": r"x\.test/{year}/\d{2}"}
    fetcher.discover_document_links(plan)
    year = str(datetime.now().year)
    assert seen == [f"https://x.test/{year}", f"https://x.test/agendas/{year}"]


_LISTING = BeautifulSoup('<base href="https://x.test/"><a href="may-board-meeting-x1">May</a>', "html.parser")
_MEETING = BeautifulSoup('<a href="/docs/Agenda%2005-14-2026%20Board.pdf">Agenda</a>', "html.parser")


def test_listing_pages_are_crawled_like_the_main_page_and_base_href_is_honoured(monkeypatch):
    fetched = []

    def fake(plan, url=None):
        fetched.append(url or plan["materials_url"])
        return _MEETING if "meeting-x" in (url or "") else _LISTING
    monkeypatch.setattr(fetcher, "fetch_page", fake)
    monkeypatch.setattr(fetcher.time, "sleep", lambda s: None)
    plan = {"id": "x", "abbreviation": "X", "investment_only": False, "honour_base_href": True,
            "materials_url": "https://x.test/calendar/board",
            "listing_pages": ["https://x.test/calendar/investment"],
            "sub_page_pattern": r"-board-meeting-x\d+"}
    docs = fetcher.discover_document_links(plan)
    assert "https://x.test/may-board-meeting-x1" in fetched
    assert "https://x.test/calendar/may-board-meeting-x1" not in fetched
    assert fetched.count("https://x.test/calendar/investment") == 1
    assert [d["meeting_date"] for d in docs] == [datetime(2026, 5, 14)]


def test_json_html_field_reads_links_out_of_a_content_api(monkeypatch):
    """NYC Police Pension: www.nyc.gov builds the page in the browser from
    apps.nyc.gov's content API, and Akamai turns headless Chromium away."""
    class R:
        status_code = 200
        text = ('{"description": "<a href=\\"/assets/nycppf/downloads/pdf/2026 September '
                'Public Agenda.pdf\\">Download the September 9, 2026 Agenda</a>"}')
        def raise_for_status(self): pass
    monkeypatch.setattr(fetcher.requests, "get", lambda *a, **k: R())
    plan = {"id": "x", "abbreviation": "X", "investment_only": False,
            "materials_url": "https://apps.nyc.gov/content-api/v1/content/nycppf/{year}",
            "materials_type": "html_links", "json_html_field": "description",
            "link_base_url": "https://www.nyc.gov/"}
    docs = fetcher.discover_document_links(plan)
    assert [d["url"] for d in docs] == [
        "https://www.nyc.gov/assets/nycppf/downloads/pdf/2026 September Public Agenda.pdf"]
    assert docs[0]["meeting_date"] == datetime(2026, 9, 9)


def test_dotted_month_day_year_dates_parse():
    """The NYC Comptroller names every meeting pack 12.03.2026-... or 1.6.2026-...

    Undated, those links skipped the MIN_DATE filter, so widening discovery to
    the library's later pages would have pulled in 2025 packs as well.
    """
    assert fetcher.parse_date_from_text(
        "12.03.2026-NYC-Teachers-Retirement-System-Investment-Meeting-Agenda-Package-Public.pdf"
    ) == datetime(2026, 12, 3)
    assert fetcher.parse_date_from_text(
        "1.6.2026-NYC-Police-Pension-Fund-Investment-Meeting-Agenda-Package-Public.pdf"
    ) == datetime(2026, 1, 6)
    assert fetcher.parse_date_from_text("11.19.2025-Public-Agenda-Notice-NYCERS-BERS.pdf") \
        == datetime(2025, 11, 19)
    # Not a date: a longer dotted number, and an impossible month.
    assert fetcher.parse_date_from_text("report-v3.1.6.2026.1.pdf") is None
    assert fetcher.parse_date_from_text("13.40.2026-notes.pdf") is None


def test_comptroller_library_is_read_past_its_first_page():
    """The library shows 15 documents a page, newest first, across 111 pages.

    Read at page one only, a pack that had rolled off before the nightly run
    was never seen: four 2026 investment meeting packs were missed that way.
    """
    plan = next(p for p in fetcher.load_plans() if p["id"] == "nycrs_comptroller")
    assert plan["listing_pages"] == [
        "https://comptroller.nyc.gov/bamlibrary/?_paged=2",
        "https://comptroller.nyc.gov/bamlibrary/?_paged=3"]
