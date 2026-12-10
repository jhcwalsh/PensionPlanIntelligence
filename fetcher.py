"""
Document discovery and PDF/DOCX downloader.

For each plan in known_plans.json, fetches the materials page, finds
links to PDFs/Word docs, and downloads any that haven't been seen before.

Plans with materials_type="playwright" use a headless browser to render
JavaScript-heavy pages before link extraction.
"""

import json
import os
import re
import time
import hashlib
from datetime import datetime
from pathlib import Path
from urllib.parse import urljoin, urlparse, unquote

import requests
from bs4 import BeautifulSoup
from rich.console import Console

from database import utcnow, Document, Plan, get_session, init_db, upsert_plan, document_exists, document_pruned
import pdf_store

console = Console(legacy_windows=False)

DOWNLOADS_DIR = Path(os.environ.get("DOWNLOADS_DIR") or (Path(__file__).parent / "downloads"))
PLANS_FILE = Path(__file__).parent / "data" / "known_plans.json"

DOC_EXTENSIONS = {".pdf", ".docx", ".doc", ".xlsx"}

# URL patterns that serve documents without a file extension
DOC_URL_PATTERNS = [
    r"/documents/[^/]+/download",        # CalPERS
    r"/media/\d+/download",              # IPERS, Drupal-based sites
    r"/download\?",                       # Generic inline downloads (ETF Wisconsin)
    r"/files/.*\?",                       # Some Drupal sites
    r"DocumentDownload\.ashx",            # EasyDNNNews CMS (TCRS Tennessee)
    r"/iip/\w+/file/getfile/",           # AgendasSuite (ERS Texas, etc.)
    r"/documents/files/governance/",     # NCRS (myncretirement.gov)
    r"/DocumentDownload\.ashx",          # DotNetNuke/EasyDNNNews (TCRS Tennessee, etc.)
    r"/documents/byfilename/",           # URS (Utah): @Folder@Name@@application@pdf/
    r"diligentoneplatform\.com/document/\d+",       # Diligent Community (FCERA, Fairfax)
    r"onboardmeetings\.com/Meeting/.+/Agenda( |%20)Document",  # OnBoard (SBCERS)
    r"efiles\.portlandoregon\.gov/record/\d+/file/document",   # Portland efiles (FPDR)
    r"granicus\.com/(Agenda|Minutes)Viewer\.php",   # Granicus (SDCERA)
    r"derp\.org/[a-z]+[-_]\d{4}(_minutes)?/?$",     # DERP: WordPress slug, 301s to the PDF
]

# A document link must match at least one of these to be kept
RELEVANT_KEYWORDS = [
    "agenda", "minutes", "board", "investment", "committee",
    "pack", "materials", "meeting", "report", "performance", "trustee"
]

# ---------------------------------------------------------------------------
# Investment-focus filter
# Links/pages must match at least one of these to be kept.
# All other committees (audit, benefits, legislative, finance, etc.) are dropped.
# ---------------------------------------------------------------------------
INVESTMENT_FOCUS = re.compile(
    r"(investment[\s\-_]committee|investment[\s\-_]board|board[\s\-_]of[\s\-_]invest"
    r"|investment[\s\-_]advisory|portfolio[\s\-_]committee|pctm"
    r"|investment[\s\-_]staff|investment[\s\-_]meeting|invest[\s\-_]material"
    r"|board[\s\-_]invest|boi[\b\-_/])",
    re.IGNORECASE,
)

# Pages/committees to explicitly exclude even if they contain the word "board"
EXCLUDE_COMMITTEES = re.compile(
    r"(audit[\s\-_]committee|finance[\s\-_]committee|benefit[\s\-_]review"
    r"|legislative[\s\-_]committee|compensation[\s\-_]committee"
    r"|personnel[\s\-_]committee|governance[\s\-_]committee"
    r"|real[\s\-_]estate[\s\-_]committee|general[\s\-_]counsel"
    r"|administration[\s\-_]committee|full[\s\-_]board(?!.*invest)"
    r"|board[\s\-_]of[\s\-_]retirement|board[\s\-_]of[\s\-_]trustee"
    r"|board[\s\-_]of[\s\-_]director)",
    re.IGNORECASE,
)

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/131.0.0.0 Safari/537.36"
    )
}


# ---------------------------------------------------------------------------
# Date / type helpers
# ---------------------------------------------------------------------------

# Each pattern captures ONE group; `_` and `-` inside it are normalised to
# `-` before strptime. The old YYYY-MM-DD entry captured three groups that
# were joined with spaces and handed to a hyphenated format, so it never
# matched: every "minutes-2026-07-29.pdf" in the corpus was undated unless
# its link text spelled the date out. Order matters — the fuller shapes come
# first so "2026-07-29" is not read as "2026-07".
DATE_PATTERNS = [
    (r"(\d{4}[_\-]\d{2}[_\-]\d{2})", ["%Y-%m-%d"]),
    (r"(\w+ \d{1,2},? \d{4})", ["%B %d %Y", "%b %d %Y"]),
    (r"(\d{1,2}[/\-]\d{1,2}[/\-]\d{2,4})", ["%m-%d-%Y", "%m-%d-%y"]),
    # Year-month (OPERS: agenda-2026-01.pdf) and month-year (NYSCRF:
    # june-2026.pdf), dated to the first of the month. The lookahead stops
    # "Act 2026-286" reading as 2026-28.
    (r"(\d{4}[_\-]\d{2})(?![_\-]?\d)", ["%Y-%m"]),
    (r"\b([A-Za-z]{3,9}[ _\-]\d{4})\b", ["%B-%Y", "%b-%Y"]),
    # Shapes added 2026-10-27, last so nothing that parsed before reads
    # differently: SCERS AGENDA-20261021, INPRS BoardMinutes06262026, KCERA
    # and Legistar 26-10-14 (tried only after m-d-y has failed), and
    # agenda-march-10-2026. The digit lookarounds keep ids and cache-busters
    # (lastModified=6392..., ?t=2026102711...) from reading as dates.
    (r"(?<!\d)(20\d{2}[01]\d[0-3]\d)(?!\d)", ["%Y%m%d"]),
    (r"(?<!\d)([01]\d[0-3]\d20\d{2})(?!\d)", ["%m%d%Y"]),
    (r"(?<!\d)(\d{2}-\d{2}-\d{2})(?!\d)", ["%y-%m-%d"]),
    (r"\b([A-Za-z]{3,9}[_\-]\d{1,2}[_\-]\d{4})\b", ["%B-%d-%Y", "%b-%d-%Y"]),
    # Added 2026-12-09, last again: the NYC Comptroller's 12.03.2026-... and
    # 1.6.2026-... The lookarounds keep a longer dotted number (a version
    # string) from reading as a date.
    (r"(?<![\d.])(\d{1,2}\.\d{1,2}\.20\d{2})(?![\d.])", ["%m.%d.%Y"]),
]


def parse_date_from_text(text: str) -> datetime | None:
    text = text.replace(",", "").strip()
    for pattern, formats in DATE_PATTERNS:
        for m in re.finditer(pattern, text, re.IGNORECASE):
            raw = re.sub(r"[_\-/ ]", "-", m.group(1))
            for fmt in formats:
                try:
                    return datetime.strptime(raw, fmt.replace(" ", "-"))
                except ValueError:
                    continue
    return None


def guess_doc_type(url: str, link_text: str) -> str:
    combined = (url + " " + link_text).lower()
    if any(w in combined for w in ["minute", "minutes"]):
        return "minutes"
    if any(w in combined for w in ["agenda"]):
        return "agenda"
    if any(w in combined for w in ["performance", "return", "investment report"]):
        return "performance"
    if any(w in combined for w in ["pack", "material", "board book", "board packet"]):
        return "board_pack"
    return "board_pack"


# ---------------------------------------------------------------------------
# Page fetching — requests (fast) or Playwright (JS-rendered)
# ---------------------------------------------------------------------------

def load_plans() -> list[dict]:
    # Explicit UTF-8: known_plans.json contains accented characters (e.g.
    # "San José") and Python's default encoding is platform-dependent
    # (cp1252 on Windows), which would otherwise produce mojibake.
    with open(PLANS_FILE, encoding="utf-8") as f:
        return json.load(f)


def fetch_page_requests(url: str) -> BeautifulSoup | None:
    try:
        resp = requests.get(url, headers=HEADERS, timeout=30,
                            verify=_verify_tls(url))
        resp.raise_for_status()
        return BeautifulSoup(resp.text, "lxml")
    except Exception as e:
        console.print(f"  [red]requests failed: {e}[/red]")
        return None


def fetch_page_playwright(url: str, wait_selector: str = None,
                          scroll: bool = True) -> BeautifulSoup | None:
    """
    Render a JS-heavy page with a headless Chromium browser and return its
    fully-rendered HTML as a BeautifulSoup object.

    - wait_selector: CSS selector to wait for before extracting HTML
    - scroll: scroll to bottom to trigger lazy-loaded content
    """
    try:
        from playwright.sync_api import sync_playwright, TimeoutError as PWTimeout

        with sync_playwright() as p:
            browser = p.chromium.launch(headless=True)
            context = browser.new_context(
                user_agent=HEADERS["User-Agent"],
                viewport={"width": 1280, "height": 900},
                # Same host-scoped exception as _verify_tls, for the same
                # reason: a browser context is per-fetch, so this stays as
                # narrow as the requests path rather than becoming a
                # browser-wide setting.
                ignore_https_errors=not _verify_tls(url),
            )
            page = context.new_page()

            console.print(f"  [dim]Playwright: loading {url}[/dim]")
            try:
                page.goto(url, wait_until="networkidle", timeout=45_000)
            except Exception:
                # networkidle can timeout on pages with long-polling; fall back
                page.goto(url, wait_until="domcontentloaded", timeout=60_000)
                time.sleep(3)

            # Wait for a specific element if specified
            if wait_selector:
                try:
                    page.wait_for_selector(wait_selector, timeout=15_000)
                except PWTimeout:
                    console.print(f"  [yellow]wait_selector '{wait_selector}' timed out, continuing[/yellow]")

            # Scroll to trigger lazy loading
            if scroll:
                for _ in range(5):
                    page.evaluate("window.scrollBy(0, window.innerHeight)")
                    time.sleep(0.4)

            # Extra settle time for SPAs
            time.sleep(1.5)

            html = page.content()
            browser.close()

        return BeautifulSoup(html, "lxml")

    except Exception as e:
        console.print(f"  [red]Playwright failed: {e}[/red]")
        return None


def fetch_page(plan: dict, url: str = None) -> BeautifulSoup | None:
    """Dispatch to requests or Playwright based on plan config."""
    target = url or plan["materials_url"]
    materials_type = plan.get("materials_type", "html_links")

    # A content API that returns the page's HTML inside a JSON field
    # (NYCPPF: www.nyc.gov builds the page in the browser from apps.nyc.gov,
    # and Akamai turns headless Chromium away from www.nyc.gov).
    if plan.get("json_html_field"):
        try:
            resp = requests.get(target, headers=HEADERS, timeout=30,
                                verify=_verify_tls(target))
            resp.raise_for_status()
            return BeautifulSoup(json.loads(resp.text)[plan["json_html_field"]], "lxml")
        except Exception as e:
            console.print(f"  [red]content API failed: {e}[/red]")
            return None

    if materials_type == "playwright":
        wait_sel = plan.get("playwright_wait_selector")
        return fetch_page_playwright(target, wait_selector=wait_sel)
    else:
        soup = fetch_page_requests(target)
        if soup is None:
            # Fallback to Playwright on requests failure
            console.print(f"  [yellow]Falling back to Playwright...[/yellow]")
            return fetch_page_playwright(target)
        return soup


# ---------------------------------------------------------------------------
# Link extraction
# ---------------------------------------------------------------------------

def is_doc_url(url: str, link_text: str) -> bool:
    """Return True if this link points to a downloadable document."""
    parsed = urlparse(url)
    ext = Path(parsed.path).suffix.lower()
    if ext in DOC_EXTENSIONS:
        return True
    # Match extensionless download patterns (CalPERS, IPERS, Drupal, etc.)
    for pattern in DOC_URL_PATTERNS:
        if re.search(pattern, url, re.IGNORECASE):
            return True
    # Link text explicitly mentions a doc type
    if re.search(r"\.(pdf|docx?|xlsx?)\b", link_text, re.IGNORECASE):
        return True
    return False


# Last-path-segment values that don't tell us anything about the document —
# usually a router endpoint rather than a real filename. When we see one of
# these we look one level up the path or fall back to the link text.
_GENERIC_LAST_SEGMENTS = {
    "open", "download", "view", "file", "default", "page", "show",
    "documentdownload", "getdocument", "documents",
    "document", "agenda document",   # Portland efiles .../file/document; OnBoard
}

# ASP.NET / PHP / JSP / CGI handler extensions. Treated as not-a-document
# extensions: the slug-source logic falls through to parent path / link text.
_HANDLER_EXTENSIONS = {".ashx", ".aspx", ".php", ".cgi", ".jsp", ".do", ".action"}


def make_filename(url: str, link_text: str) -> str:
    """Generate a clean filename for a document URL.

    Three messy URL shapes the simple "use the basename" approach gets wrong:

    1. ASP.NET handlers like ``/DocumentDownload.ashx?id=4567`` — basename is
       ``DocumentDownload.ashx`` which becomes ``DocumentDownload-ashx.ashx``
       under naive slugification. Recognise handler extensions and treat the
       URL basename as unhelpful; prefer the parent path segment or link text.
    2. Generic "router" basenames like ``/.../15-2025-acfr/open`` (NCRS) or
       ``/.../report/download`` — the basename is meaningless; the parent
       segment is what carries the document's identity.
    3. URLs with no extension at all — assume ``.pdf`` (pension sites are
       overwhelmingly PDF).
    """
    parsed = urlparse(url)
    name = Path(parsed.path).name
    ext = Path(parsed.path).suffix.lower()

    # 0) URS's document router joins the folder path, the document's own
    #    name and its MIME type into one "@"-separated segment:
    #    /documents/byfilename/@Public Web Documents@URS@...@09-09-2026Agenda
    #    @@application@pdf/. The piece before "@@" is the name; after it,
    #    the type. Slugifying the whole segment gave every document the
    #    same sixty characters of folder path.
    if "@@" in name:
        stem_part, _, mime = name.partition("@@")
        slug = re.sub(r"[^\w\-]", "-", unquote(stem_part.split("@")[-1]))[:60].strip("-")
        if slug:
            mime_ext = "." + mime.split("@")[-1].lower()
            return slug + (mime_ext if mime_ext in DOC_EXTENSIONS else ".pdf")

    # 1) Real document filename — use it as-is.
    if ext in DOC_EXTENSIONS and name:
        return name

    # 2) Pick the best slug source. Order: meaningful basename → parent
    # segment when basename is unhelpful → link_text → URL hash.
    parts = [p for p in parsed.path.split("/") if p]
    last_stem = unquote(Path(name).stem).lower() if name else ""
    basename_unhelpful = (
        ext in _HANDLER_EXTENSIONS
        or last_stem in _GENERIC_LAST_SEGMENTS
        or not last_stem
    )

    # Parent segments nearest first, generic ones skipped (stripping any
    # extension): Portland's /record/18127533/file/document is named by its
    # record number, not by "file".
    parents = [Path(p).stem for p in reversed(parts[:-1])
               if unquote(Path(p).stem).lower() not in _GENERIC_LAST_SEGMENTS]
    from_link_text = False
    if not basename_unhelpful:
        slug_source = Path(name).stem
    elif parents:
        slug_source = parents[0]
    elif link_text and link_text.strip():
        slug_source = link_text.strip()
        from_link_text = True
    else:
        slug_source = ""

    slug = re.sub(r"[^\w\-]", "-", slug_source)[:60].strip("-")
    if not slug:
        slug = hashlib.md5(url.encode()).hexdigest()[:12]
    elif from_link_text:
        # Link text is often just "Agenda" (Granicus), and download_document
        # reuses a file already on disk under the same name, so two documents
        # would share one file's text. The URL hash keeps them apart.
        slug = f"{slug[:51]}-{hashlib.md5(url.encode()).hexdigest()[:8]}"

    # 3) Final extension: link_text wins if it mentions one, else preserve
    # a real document extension from the URL, else default to .pdf. We
    # explicitly DROP handler extensions (.ashx etc.) here — they're not
    # the actual content type.
    text_ext_match = re.search(r"\.(pdf|docx?|xlsx?)\b", link_text, re.IGNORECASE)
    if text_ext_match:
        final_ext = "." + text_ext_match.group(1).lower()
    elif ext in DOC_EXTENSIONS:
        final_ext = ext
    else:
        final_ext = ".pdf"

    return f"{slug}{final_ext}"


def is_investment_related(url: str, link_text: str, page_url: str = "") -> bool:
    """
    Return True only if this document or its page context is investment
    committee / board of investments related.

    When a plan uses investment_only=True (default), non-investment committee
    documents are dropped here. Plans can set investment_only=False to keep all.
    """
    combined = f"{url} {link_text} {page_url}"
    if EXCLUDE_COMMITTEES.search(combined):
        return False
    # If the page URL itself is investment-focused, trust all docs on that page
    if INVESTMENT_FOCUS.search(page_url):
        return True
    # Otherwise require an investment signal in the link/URL
    if INVESTMENT_FOCUS.search(combined):
        return True
    return False


def extract_doc_links(soup: BeautifulSoup, base_url: str,
                      investment_only: bool = True,
                      keep_all_documents: bool = False) -> list[dict]:
    """Extract document links from a BeautifulSoup page.

    ``keep_all_documents`` skips the RELEVANT_KEYWORDS check for a page that
    is already nothing but the documents we want — NYSCRF's monthly reports
    are linked as "June", "May", ... to june-2026.pdf, and no keyword in
    either the text or the URL says agenda, board or report.
    """
    found = []
    seen_urls = set()

    for a_tag in soup.find_all("a", href=True):
        href = a_tag["href"].strip().rstrip('"\'> ')  # fix malformed href endings
        link_text = a_tag.get_text(strip=True)

        full_url = urljoin(base_url, href)

        if not is_doc_url(full_url, link_text):
            continue
        if full_url in seen_urls:
            continue
        seen_urls.add(full_url)

        combined = (full_url + " " + link_text).lower()
        if not keep_all_documents and not any(kw in combined for kw in RELEVANT_KEYWORDS):
            continue

        if investment_only and not is_investment_related(full_url, link_text, base_url):
            continue

        filename = make_filename(full_url, link_text)
        meeting_date = parse_date_from_text(link_text) or parse_date_from_text(full_url)
        doc_type = guess_doc_type(full_url, link_text)

        found.append({
            "url": full_url,
            "filename": filename,
            "doc_type": doc_type,
            "link_text": link_text,
            "meeting_date": meeting_date,
        })

    return found


_EMBEDDED_DOC_URL_RE = re.compile(
    r'https?://[^\s"\'<>\\]+?\.(?:pdf|docx?|xlsx?)\b', re.IGNORECASE)


def extract_embedded_doc_urls(soup: BeautifulSoup,
                              investment_only: bool = True) -> list[dict]:
    """Pull document URLs out of a page that never renders them as anchors.

    Some sites hand the browser a JSON blob and build the links client-side,
    so `<a href>` scraping sees a nav menu and nothing else. NM PERA is the
    case this exists for: its meetings page carries 700+ PDF URLs inside
    `npbmmaf_fileN_link` keys and not one `<a>` pointing at a document.

    Opt-in per plan via `scan_embedded_urls`, never automatic. Running this
    everywhere would sweep up stray PDFs from analytics payloads and footer
    boilerplate on plans whose anchor scraping already works, and a plan that
    genuinely publishes nothing would start reporting documents it does not
    have. The link text that `extract_doc_links` uses for dates and doc types
    is not available here, so filenames and dates come from the URL alone.
    """
    found = []
    seen = set()
    for full_url in _EMBEDDED_DOC_URL_RE.findall(str(soup)):
        full_url = full_url.rstrip('\\"\'')
        if full_url in seen:
            continue
        seen.add(full_url)
        if not any(kw in full_url.lower() for kw in RELEVANT_KEYWORDS):
            continue
        if investment_only and not is_investment_related(full_url, "", ""):
            continue
        found.append({
            "url": full_url,
            "filename": make_filename(full_url, ""),
            "doc_type": guess_doc_type(full_url, ""),
            "link_text": "",
            "meeting_date": parse_date_from_text(full_url),
        })
    return found


def find_sub_pages(soup: BeautifulSoup, base_url: str, pattern: str,
                   max_sub_pages: int = 12,
                   skip_committee_filter: bool = False) -> list[str]:
    """
    Find internal sub-page links matching a regex pattern.
    Used for two-level crawls (e.g. CalPERS main → per-meeting sub-pages).

    skip_committee_filter: set True when the materials_url is already scoped to
    an investment-relevant section (e.g. a specific event-type page) so the
    EXCLUDE_COMMITTEES check doesn't incorrectly drop valid meeting links.
    """
    sub_urls = []
    seen = set()
    for a_tag in soup.find_all("a", href=True):
        href = a_tag["href"].strip()
        link_text = a_tag.get_text(strip=True)
        full_url = urljoin(base_url, href)
        if full_url in seen:
            continue
        if re.search(pattern, full_url, re.IGNORECASE):
            # Optionally exclude non-investment sub-pages based on URL+text
            if skip_committee_filter or not EXCLUDE_COMMITTEES.search(full_url + " " + link_text):
                seen.add(full_url)
                sub_urls.append(full_url)
        if len(sub_urls) >= max_sub_pages:
            break
    return sub_urls


def _fill_year(value: str) -> str:
    return value.replace("{year}", str(datetime.now().year))


def _link_base(plan: dict, soup: BeautifulSoup, page_url: str) -> str:
    """The URL a page's relative links resolve against.

    ``link_base_url`` names it outright (NYCPPF: the links come out of an
    apps.nyc.gov API but are paths on www.nyc.gov). ``honour_base_href`` obeys
    the page's own <base href> (Sonoma: every meeting link is a bare slug
    under the site root, which resolved against the calendar path 404s).
    Opt-in, so no plan whose stored URLs came from page-relative joins
    starts producing different URLs for the same documents.
    """
    if plan.get("link_base_url"):
        return plan["link_base_url"]
    if plan.get("honour_base_href"):
        tag = soup.find("base", href=True)
        if tag:
            return urljoin(page_url, tag["href"])
    return page_url


def discover_document_links(plan: dict) -> list[dict]:
    """
    Fetch the plan's materials page and return a list of document dicts.
    Handles static HTML, JS-rendered, and two-level crawl patterns.
    Plans with investment_only=False skip the investment filter (default True).

    ``{year}`` in materials_url, listing_pages, extra_pages or
    sub_page_pattern is the current year, for sites that file each year's
    meetings in their own folder (VPIC, SCERA, NYCPPF): no January edit.
    ``listing_pages`` are crawled exactly like materials_url, sub-pages and
    all (SCERA keeps board and investment-committee calendars apart).
    """
    plan = dict(plan)
    for key in ("materials_url", "sub_page_pattern"):
        if plan.get(key):
            plan[key] = _fill_year(plan[key])
    for key in ("listing_pages", "extra_pages"):
        if plan.get(key):
            plan[key] = [_fill_year(u) for u in plan[key]]

    materials_url = plan["materials_url"]
    investment_only = plan.get("investment_only", True)
    keep_all = plan.get("keep_all_documents", False)
    console.print(f"[cyan]Discovering documents for {plan['abbreviation']}...[/cyan]")

    soup = fetch_page(plan)
    if soup is None:
        return []

    found = []
    followed = set()
    listings = [(materials_url, soup)] + [
        (u, fetch_page(plan, url=u)) for u in plan.get("listing_pages", [])]
    for page_url, page in listings:
        if page is None:
            continue
        base = _link_base(plan, page, page_url)
        found.extend(extract_doc_links(page, base, investment_only=investment_only,
                                       keep_all_documents=keep_all))

        # Pages that build their document links in the browser (see
        # extract_embedded_doc_urls). Opt-in: anchor scraping sees nothing here.
        if plan.get("scan_embedded_urls"):
            found.extend(extract_embedded_doc_urls(page, investment_only=investment_only))

        # Two-level crawl: follow sub-pages matching a URL pattern before extracting docs
        sub_page_pattern = plan.get("sub_page_pattern")
        if sub_page_pattern:
            sub_pages = [u for u in find_sub_pages(
                page, base, sub_page_pattern,
                max_sub_pages=plan.get("max_sub_pages", 12),
                skip_committee_filter=plan.get("sub_page_skip_committee_filter", False))
                if u not in followed]
            followed.update(sub_pages)
            console.print(f"  Following [dim]{len(sub_pages)}[/dim] sub-pages...")
            for sub_url in sub_pages:
                sub_soup = fetch_page(plan, url=sub_url)
                if sub_soup:
                    found.extend(extract_doc_links(sub_soup, _link_base(plan, sub_soup, sub_url),
                                                   investment_only=investment_only,
                                                   keep_all_documents=keep_all))
                time.sleep(0.5)

    # Additional explicit extra_pages (e.g. LACERA Board of Investments)
    for sub_url in plan.get("extra_pages", []):
        sub_soup = fetch_page(plan, url=sub_url)
        if sub_soup:
            # extra_pages are already investment-scoped, skip filter
            found.extend(extract_doc_links(sub_soup, _link_base(plan, sub_soup, sub_url),
                                           investment_only=False))

    # Deduplicate, dropping anything the plan's exclude_url_pattern names
    # (PSPRS: one-page meeting notices published beside every agenda)
    exclude = plan.get("exclude_url_pattern")
    seen = set()
    unique = []
    for d in found:
        if exclude and re.search(exclude, d["url"], re.IGNORECASE):
            continue
        if d["url"] not in seen:
            seen.add(d["url"])
            unique.append(d)

    console.print(f"  Found [green]{len(unique)}[/green] document links")
    return unique


# ---------------------------------------------------------------------------
# Download
# ---------------------------------------------------------------------------

def _is_valid_pdf(path: Path) -> bool:
    """Return True iff the file starts with the PDF magic header ``%PDF-``.

    Used to reject HTML error pages (404, 403, "Just a moment...") served
    with a ``.pdf`` URL. Mirrors the check in ``refresh_cafrs.py``.
    """
    try:
        with open(path, "rb") as f:
            return f.read(5).startswith(b"%PDF-")
    except OSError:
        return False


def _sole_pdf_link(html: bytes, base_url: str) -> str | None:
    """The one PDF a landing page points at, or None if it is not that simple.

    Deliberately strict. A page offering several PDFs is a listing, and
    guessing which one belongs to this document row would attach the wrong
    file to it -- worse than a gap, because a gap is visible. Only an
    unambiguous page (every PDF link resolving to a single URL) is followed.
    """
    try:
        text = html.decode("utf-8", "ignore")
    except Exception:                                       # noqa: BLE001
        return None
    hrefs = re.findall(r'href=["\']([^"\']+\.pdf[^"\']*)["\']', text, re.I)
    if not hrefs:
        return None
    resolved = {urljoin(base_url, h) for h in hrefs}
    return resolved.pop() if len(resolved) == 1 else None


_JS_LOCATION_REPLACE = re.compile(
    r"window\.location\s*=\s*window\.location\.toString\(\)\s*\.replace\("
    r"\s*[\"']([^\"']+)[\"']\s*,\s*[\"']([^\"']+)[\"']\s*\)")


def _js_redirect_target(html: bytes, url: str) -> str | None:
    """The URL a "Downloading, please wait..." interstitial sends you to.

    San Diego's OnBase Agenda Online answers every ``DownloadFile`` link with
    1,435 bytes of HTML holding a spinner and one line of jQuery that rewrites
    its own address to ``DownloadFileBytes``. It is a redirect implemented in
    JavaScript rather than a status code, so every non-browser fetch stores the
    spinner -- which is what made SDCERS look blocked for weeks when nothing
    was blocking it. The interstitial was never read; only its size was.

    The rewrite is taken from the page rather than hardcoded. OnBase is one
    vendor among many and the next such interstitial will name different
    routes; reading the instruction the page actually gives works for all of
    them, and refuses when the page does not give one.
    """
    try:
        text = html.decode("utf-8", "ignore")
    except Exception:                                       # noqa: BLE001
        return None
    m = _JS_LOCATION_REPLACE.search(text)
    if not m:
        return None
    old, new = m.group(1), m.group(2)
    # The page guards its own rewrite with indexOf(new) < 0, and it has to:
    # "DownloadFileBytes" contains "DownloadFile", so re-applying the replace
    # yields "DownloadFileBytesBytes" and a 404. Mirror the guard rather than
    # test target != url, which does not catch a substring rewrite.
    if new in url or old not in url:
        return None
    target = url.replace(old, new)
    return target if target != url else None


# Hosts whose TLS chain is incomplete, where verification is skipped.
#
# board.sdcers.gov serves its leaf certificate without the intermediate, so
# every verifying client fails: requests raises SSLError, Playwright reports
# "unable to verify the first certificate". The server is at fault and we
# cannot fix it, but these are public board minutes, and the fetched bytes are
# content-hashed into R2 regardless -- so the exposure is a man-in-the-middle
# feeding us the wrong public agenda, not credential loss.
#
# Scoped to exact hostnames on purpose. A global verify=False would silently
# disable verification for all 148 plans, which is a far larger change than
# the one plan that needs it, and invisible once merged.
TLS_INCOMPLETE_CHAIN_HOSTS = frozenset({"board.sdcers.gov"})


def _verify_tls(url: str) -> bool:
    return urlparse(url).hostname not in TLS_INCOMPLETE_CHAIN_HOSTS


def download_document(url: str, dest_dir: Path, filename: str,
                      _follow_once: bool = True) -> tuple[Path | None, int]:
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / filename

    if dest.exists():
        if dest.suffix.lower() == ".pdf" and not _is_valid_pdf(dest):
            console.print(
                f"  [yellow]Cached file at {dest.name} isn't a valid PDF; "
                f"re-downloading[/yellow]"
            )
            try:
                dest.unlink()
            except OSError:
                pass
        else:
            return dest, dest.stat().st_size

    try:
        resp = requests.get(url, headers=HEADERS, timeout=60, stream=True,
                            verify=_verify_tls(url))
        resp.raise_for_status()

        cd = resp.headers.get("Content-Disposition", "")
        cd_match = re.search(r'filename="?([^";\n]+)"?', cd)
        if cd_match:
            filename = cd_match.group(1).strip()
            dest = dest_dir / filename

        with open(dest, "wb") as f:
            for chunk in resp.iter_content(chunk_size=8192):
                f.write(chunk)

        if dest.suffix.lower() == ".pdf" and not _is_valid_pdf(dest):
            html = dest.read_bytes()
            try:
                dest.unlink()
            except OSError:
                pass

            # Some catalogues publish a landing page where a document URL is
            # expected. Rhode Island's board packs are the case here: the
            # scraper stores the CKAN dataset page, whose HTML links the
            # actual PDF once. Following that link is the difference between
            # nine recoverable documents and nine dead ones.
            if _follow_once:
                # A JavaScript interstitial is checked first: it names its own
                # target exactly, where _sole_pdf_link only guesses from links
                # that happen to end in .pdf. The spinner page has no such
                # link, so the order matters only for pages that have both.
                jump = _js_redirect_target(html, url)
                if jump:
                    console.print(f"  [dim]Download interstitial; following "
                                  f"its redirect[/dim]")
                    return download_document(jump, dest_dir, filename,
                                             _follow_once=False)

                target = _sole_pdf_link(html, url)
                if target and target != url:
                    console.print(f"  [dim]Landing page; following its PDF "
                                  f"link[/dim]")
                    return download_document(target, dest_dir, filename,
                                             _follow_once=False)

            console.print(
                f"  [red]Download for {url} returned non-PDF content "
                f"(likely HTML error page); rejecting[/red]"
            )
            return None, 0

        return dest, dest.stat().st_size

    except Exception as e:
        console.print(f"  [red]Download failed for {url}: {e}[/red]")
        return None, 0


# ---------------------------------------------------------------------------
# Main entry point
# ---------------------------------------------------------------------------

MIN_DATE = datetime(2026, 1, 1)


def run_fetcher(plan_ids: list[str] = None, max_docs_per_plan: int = 50):
    init_db()
    plans = load_plans()

    if plan_ids:
        plans = [p for p in plans if p["id"] in plan_ids]

    session = get_session()
    total_new = 0

    # Say out loud whether PDFs are being retained. store_document's "R2 not
    # configured" line is logger.debug and nothing here calls
    # logging.basicConfig, so three of the four R2_* secrets set would leave
    # the daily pipeline green forever while retention silently never
    # happened. One line at the start and one at the end, outside the
    # per-document loop.
    r2_cfg = pdf_store.config_from_env()
    if r2_cfg:
        console.print(f"[dim]PDF retention: on (R2 bucket {r2_cfg.bucket})[/dim]")
    else:
        console.print("[yellow]PDF retention: OFF -- R2_ACCOUNT_ID / "
                      "R2_ACCESS_KEY_ID / R2_SECRET_ACCESS_KEY / R2_BUCKET "
                      "are not all set. PDFs will not be kept.[/yellow]")
    retained = retention_failed = 0

    try:
        for plan_data in plans:
            upsert_plan(session, plan_data)
        session.commit()

        for plan_data in plans:
            console.rule(f"[bold]{plan_data['abbreviation']}[/bold]")

            # Skip documents dated before MIN_DATE, and do it before the cap: a
            # page listing years of history ahead of this year (PSPRS: 456
            # links) would otherwise spend every slot on documents skipped
            # here. date=None means the link carried no parseable date -- keep
            # those, so a site that does not date its links is never silently
            # truncated here.
            doc_links = [d for d in discover_document_links(plan_data)
                         if not (d.get("meeting_date") and d["meeting_date"] < MIN_DATE)]
            plan_dir = DOWNLOADS_DIR / plan_data["id"]
            new_count = 0
            used_names = set()

            # The cap counts documents added this run, not links looked at:
            # sliced first, a plan with more current links than the cap would
            # fill every slot with ones already stored and never reach the rest.
            for doc_info in doc_links:
                if new_count >= max_docs_per_plan:
                    break
                url = doc_info["url"]

                if document_exists(session, url):
                    continue

                if document_pruned(session, url):
                    continue

                # download_document reuses a file already on disk under the
                # same name. Every URL reaching here is not yet stored, so a
                # name already taken (this run, or on disk) is a different
                # document: BCERS files every month's agenda as Open-Agenda.pdf.
                filename = doc_info["filename"]
                if filename in used_names or (plan_dir / filename).exists():
                    stem, dot, ext = filename.rpartition(".")
                    tag = hashlib.md5(url.encode()).hexdigest()[:8]
                    filename = f"{stem}-{tag}.{ext}" if dot else f"{filename}-{tag}"
                used_names.add(filename)
                local_path, size = download_document(url, plan_dir, filename)
                now = utcnow()

                doc = Document(
                    plan_id=plan_data["id"],
                    url=url,
                    filename=doc_info["filename"],
                    doc_type=doc_info["doc_type"],
                    local_path=str(local_path) if local_path else None,
                    file_size_bytes=size,
                    downloaded_at=now if local_path else None,
                    extraction_status="pending" if local_path else "failed",
                    meeting_date=doc_info.get("meeting_date"),
                )
                session.add(doc)
                # Committed per document, not per plan. Neon's
                # idle_in_transaction_session_timeout is 5 minutes, and a plan
                # with many large PDFs can spend longer than that between its
                # first add and the end of the plan — the transaction would be
                # terminated mid-run. Safe because dedup is by URL
                # (document_exists above), so a re-run skips whatever landed:
                # partial progress is resumable rather than lost.
                #
                # A transaction is still briefly open across one document's
                # download, opened by the document_exists SELECT above. One
                # file is comfortably inside the budget; a plan's worth is not.
                session.commit()

                # Retain the PDF while it still exists. The runner is
                # destroyed at the end of the job, and 2,633 documents in the
                # corpus already have no recoverable local file. Non-fatal by
                # design: store_document swallows and logs, so an R2 outage
                # costs retention for a day, not the fetch.
                if local_path:
                    if pdf_store.store_document(session, doc, local_path):
                        retained += 1
                    else:
                        retention_failed += 1

                new_count += 1
                total_new += 1

                time.sleep(0.5)

            session.commit()
            console.print(f"  [green]{new_count} new documents saved[/green]")

    finally:
        session.close()

    console.print(f"\n[bold green]Done. {total_new} new documents across all plans.[/bold green]")
    if r2_cfg:
        colour = "red" if retention_failed else "green"
        console.print(f"[bold {colour}]PDF retention: {retained} retained, "
                      f"{retention_failed} failed.[/bold {colour}]")
    return total_new


if __name__ == "__main__":
    import sys
    plan_ids = sys.argv[1:] if len(sys.argv) > 1 else None
    run_fetcher(plan_ids=plan_ids)
