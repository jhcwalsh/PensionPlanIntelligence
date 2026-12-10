"""The year note as a one-to-two page PDF for an investment professional.

Laid out here and not through ``insights.render``: that renderer turns
markdown into a plain document, and this wants a header band, a strip of key
figures and two small tables beside the prose.

Everything outside the prose is drawn from the dossier by code, so the tiles
and tables need no number check: they cannot say anything the data does not.
A tile or a table with nothing behind it is left out; the page never says what
is missing.
"""
from __future__ import annotations

import io
import re
from datetime import date
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.enums import TA_RIGHT
from reportlab.lib.pagesizes import LETTER
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import inch
from reportlab.platypus import (BaseDocTemplate, Frame, KeepTogether, PageTemplate,
                                Paragraph, Spacer, Table, TableStyle)

NAVY = colors.HexColor("#12284C")
TEAL = colors.HexColor("#1F7A8C")
INK = colors.HexColor("#1B1F24")
GREY = colors.HexColor("#5B6673")
RULE = colors.HexColor("#C9D1DB")
TILE = colors.HexColor("#F2F5F9")

PAGE_W, PAGE_H = LETTER
MARGIN = 0.7 * inch
BAND_H = 1.05 * inch
WIDTH = PAGE_W - 2 * MARGIN

SECTIONS = ("performance", "investments", "ips", "staffing", "other")
HEADINGS = {"performance": "Performance", "investments": "New investments",
            "ips": "Investment policy", "staffing": "People",
            "other": "Other key developments"}

CLASS_NAMES = {
    "total": "Total fund", "private_equity": "Private equity", "private_credit": "Private credit",
    "real_estate": "Real estate", "real_assets": "Real assets", "infrastructure": "Infrastructure",
    "real_assets_infrastructure": "Infrastructure", "hedge_funds": "Hedge funds",
    "hedge_funds_absolute_return": "Hedge funds", "opportunistic_other": "Opportunistic",
    "cash_short_term": "Cash",
    "public_equity_us": "US equity", "public_equity_non_us": "Non-US equity",
    "public_equity_global": "Global equity", "public_equity": "Public equity",
    "fixed_income_core": "Core fixed income", "fixed_income_credit": "Credit",
    "fixed_income": "Fixed income", "cash": "Cash",
}
_STALE_DAYS = 200
# The order a reader looks for them in.
_ORDER = list(CLASS_NAMES)

_BODY = ParagraphStyle("body", fontName="Helvetica", fontSize=9.4, leading=13.2,
                       textColor=INK, spaceAfter=5)
_H = ParagraphStyle("h", fontName="Helvetica-Bold", fontSize=10.5, leading=13, textColor=NAVY)
_ASOF = ParagraphStyle("asof", fontName="Helvetica-Oblique", fontSize=7.8, leading=13,
                       textColor=GREY, alignment=TA_RIGHT)
_TILE_NUM = ParagraphStyle("tn", fontName="Helvetica-Bold", fontSize=17, leading=20, textColor=NAVY)
_TILE_LAB = ParagraphStyle("tl", fontName="Helvetica", fontSize=7.6, leading=9.6, textColor=GREY)
_CELL = ParagraphStyle("cell", fontName="Helvetica", fontSize=8.2, leading=10.4, textColor=INK)
_CELL_R = ParagraphStyle("cellr", parent=_CELL, alignment=TA_RIGHT)
_HEAD = ParagraphStyle("head", fontName="Helvetica-Bold", fontSize=7.4, leading=9.6, textColor=GREY)
_HEAD_R = ParagraphStyle("headr", parent=_HEAD, alignment=TA_RIGHT)
_SRC = ParagraphStyle("src", fontName="Helvetica", fontSize=6.8, leading=8.8, textColor=GREY)


def _day(iso: str | None, short: bool = False) -> str:
    if not iso:
        return ""
    d = date.fromisoformat(iso)
    return f"{d.day} {d:%b %Y}" if short else f"{d.day} {d:%B %Y}"


def _pct(value) -> str:
    return "" if value is None else f"{value:.1f}%"


def class_name(key: str) -> str:
    return CLASS_NAMES.get(key) or key.replace("_", " ").capitalize()


def row_name(row: dict) -> str:
    """What to call a performance row: the class, or the slice of it the document measured."""
    from .performance import is_segment
    label = row.get("source_label")
    if row["asset_class"] == "total" or not label or not is_segment(label):
        return class_name(row["asset_class"])
    label = re.sub(r"^\w+-", "", label.strip())                       # "NYCERS-TOTAL ..."
    label = re.sub(r"^total\s+", "", label, flags=re.I)
    label = re.sub(r"\s+-\s+(?:gross|net)\b.*$", "", label, flags=re.I)
    return label.lower().capitalize()[:30]


def _money(millions: float) -> str:
    return f"${millions / 1000:.1f}bn" if millions >= 1000 else f"${millions:,.0f}m"


def key_figures(dossier: dict) -> list[tuple[str, str]]:
    """Up to four (figure, label) tiles. Only what the dossier holds."""
    tiles: list[tuple[str, str]] = []
    total = {r["horizon"]: r for r in dossier["performance"]["rows"]
             if r["asset_class"] == "total" and r.get("date_known", True)}
    for horizon, words in (("annual", "1 year"), ("3y", "3 years"), ("10y", "10 years")):
        r = total.get(horizon)
        if r is None:
            continue
        label = f"Total fund, {words} to {_day(r['as_of'], short=True)}"
        if r.get("benchmark_pct") is not None:
            label += f"<br/>Benchmark {_pct(r['benchmark_pct'])}"
        tiles.append((_pct(r["return_pct"]), label))
    annual = dossier.get("annual_report")
    if not tiles and annual:
        fund = {r["period"]: r for r in annual["returns"] if r["scope"] == "total_fund"}
        for period, words in (("1y", "1 year"), ("3y", "3 years"), ("10y", "10 years")):
            r = fund.get(period)
            if r is None:
                continue
            label = f"Total fund, {words}, FY{annual['fiscal_year']} annual report"
            if r.get("benchmark_pct") is not None:
                label += f"<br/>Benchmark {_pct(r['benchmark_pct'])}"
            tiles.append((_pct(r["return_pct"]), label))
    totals = dossier["investments"]["totals"]
    if totals:
        count = sum(t["count"] for t in totals.values())
        sized = sum(t["total_millions"] or 0 for t in totals.values())
        n_sized = sum(t.get("sized", 0) for t in totals.values())
        label = "New private-market and hedge fund commitments"
        if sized:
            label += f"<br/>{_money(sized)} across the {n_sized} with a stated size"
        tiles.append((str(count), label))
    return tiles[:4]


def performance_table(dossier: dict) -> list[list[str]]:
    """One-year returns by asset class: name, return, benchmark, date to."""
    rows = [r for r in dossier["performance"]["rows"]
            if r["horizon"] == "annual" and r.get("date_known", True)]
    # A row far behind the newest sits badly beside it in one table.
    newest = max((date.fromisoformat(r["as_of"]) for r in rows), default=None)
    rows = [r for r in rows if (newest - date.fromisoformat(r["as_of"])).days <= _STALE_DAYS]
    rows.sort(key=lambda r: (_ORDER.index(r["asset_class"]) if r["asset_class"] in _ORDER
                             else len(_ORDER), r["asset_class"]))
    return [[row_name(r), _pct(r["return_pct"]), _pct(r.get("benchmark_pct")),
             _day(r["as_of"], short=True)] for r in rows]


def commitments_table(dossier: dict) -> list[list[str]]:
    """Commitments by class: name, number of funds, total of those with a size."""
    out = []
    for name, t in sorted(dossier["investments"]["totals"].items(),
                          key=lambda kv: -(kv[1]["total_millions"] or 0)):
        out.append([name, str(t["count"]),
                    _money(t["total_millions"]) if t["total_millions"] else ""])
    return out


def _grid(head: list[str], rows: list[list[str]], widths: list[float]) -> Table:
    data = [[Paragraph(h, _HEAD if i == 0 else _HEAD_R) for i, h in enumerate(head)]]
    data += [[Paragraph(escape(c), _CELL if i == 0 else _CELL_R) for i, c in enumerate(r)]
             for r in rows]
    t = Table(data, colWidths=widths, hAlign="LEFT")
    t.setStyle(TableStyle([
        ("LINEBELOW", (0, 0), (-1, 0), 0.6, NAVY),
        ("LINEBELOW", (0, 1), (-1, -1), 0.25, RULE),
        ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
        ("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 4),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
    ]))
    return t


def _tiles(tiles: list[tuple[str, str]]) -> Table:
    gap = 0.12 * inch
    w = (WIDTH - gap * (len(tiles) - 1)) / len(tiles)
    cells, widths = [], []
    for i, (figure, label) in enumerate(tiles):
        if i:
            cells.append("")
            widths.append(gap)
        cells.append([Paragraph(escape(figure), _TILE_NUM), Paragraph(label, _TILE_LAB)])
        widths.append(w)
    t = Table([cells], colWidths=widths)
    style = [("VALIGN", (0, 0), (-1, -1), "TOP"),
             ("TOPPADDING", (0, 0), (-1, -1), 7), ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
             ("LEFTPADDING", (0, 0), (-1, -1), 9), ("RIGHTPADDING", (0, 0), (-1, -1), 6)]
    for i in range(0, len(cells), 2):
        style += [("BACKGROUND", (i, 0), (i, 0), TILE), ("LINEABOVE", (i, 0), (i, 0), 2, TEAL)]
    t.setStyle(TableStyle(style))
    return t


def _heading(section: str, dossier: dict) -> Table:
    as_of = dossier[section].get("as_of")
    t = Table([[Paragraph(HEADINGS[section].upper(), _H),
                Paragraph(f"Latest source {_day(as_of)}" if as_of else "", _ASOF)]],
              colWidths=[WIDTH * 0.6, WIDTH * 0.4])
    t.setStyle(TableStyle([("LINEBELOW", (0, 0), (-1, 0), 0.8, NAVY),
                           ("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                           ("TOPPADDING", (0, 0), (-1, -1), 0), ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
                           ("VALIGN", (0, 0), (-1, -1), "BOTTOM")]))
    return t


def _prose_and_table(text: str, table: Table | None, table_width: float) -> list:
    """Prose with a small table to its right, or prose alone."""
    paras = [Paragraph(escape(p.strip()), _BODY) for p in text.split("\n\n") if p.strip()]
    if table is None:
        return paras
    gap = 0.22 * inch
    t = Table([[paras, "", table]], colWidths=[WIDTH - table_width - gap, gap, table_width])
    t.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP"),
                           ("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 0),
                           ("TOPPADDING", (0, 0), (-1, -1), 0), ("BOTTOMPADDING", (0, 0), (-1, -1), 0)]))
    return [t]


def _sources(dossier: dict) -> list:
    if not dossier["sources"]:
        return []
    items = []
    for s in dossier["sources"]:
        name = escape(s["filename"] if len(s["filename"]) <= 62 else s["filename"][:59] + "...")
        link = f'<link href="{escape(s["url"])}" color="#1F7A8C">{name}</link>'
        items.append(Paragraph(f"{_day(s['date'], short=True) or 'Undated'} &nbsp; {link}", _SRC))
    half = (len(items) + 1) // 2
    left, right = items[:half], items[half:]
    t = Table([[left, right]], colWidths=[WIDTH / 2, WIDTH / 2])
    t.setStyle(TableStyle([("VALIGN", (0, 0), (-1, -1), "TOP"),
                           ("LEFTPADDING", (0, 0), (-1, -1), 0), ("RIGHTPADDING", (0, 0), (-1, -1), 8),
                           ("TOPPADDING", (0, 0), (-1, -1), 0), ("BOTTOMPADDING", (0, 0), (-1, -1), 0)]))
    head = Table([[Paragraph("SOURCES", ParagraphStyle("sh", parent=_H, fontSize=8.5, textColor=GREY))]],
                 colWidths=[WIDTH])
    head.setStyle(TableStyle([("LINEBELOW", (0, 0), (-1, 0), 0.5, RULE),
                              ("LEFTPADDING", (0, 0), (-1, -1), 0),
                              ("BOTTOMPADDING", (0, 0), (-1, -1), 2)]))
    return [Spacer(1, 8), KeepTogether([head, Spacer(1, 4), t])]


def render(dossier: dict, texts: dict[str, str], run_date: date) -> bytes:
    """The note as PDF bytes. ``texts`` is the checked prose, by section."""
    plan, w = dossier["plan"], dossier["window"]
    covers = f"{_day(w['start'])} to {_day(w['end'])}"
    prepared = f"Prepared {run_date.day} {run_date:%B %Y}"

    def first_page(canvas, doc):
        canvas.saveState()
        canvas.setFillColor(NAVY)
        canvas.rect(0, PAGE_H - BAND_H, PAGE_W, BAND_H, stroke=0, fill=1)
        canvas.setFillColor(TEAL)
        canvas.rect(0, PAGE_H - BAND_H - 3, PAGE_W, 3, stroke=0, fill=1)
        canvas.setFillColor(colors.white)
        name, size = plan["name"], 18
        while canvas.stringWidth(name, "Helvetica-Bold", size) > WIDTH and size > 11:
            size -= 0.5
        canvas.setFont("Helvetica-Bold", size)
        canvas.drawString(MARGIN, PAGE_H - 0.50 * inch, name)
        canvas.setFont("Helvetica", 9.5)
        canvas.setFillColor(colors.HexColor("#C7D3E3"))
        canvas.drawString(MARGIN, PAGE_H - 0.78 * inch, f"Year in review   |   {covers}")
        canvas.drawRightString(PAGE_W - MARGIN, PAGE_H - 0.78 * inch, prepared)
        canvas.restoreState()
        footer(canvas, doc)

    def footer(canvas, doc):
        canvas.saveState()
        canvas.setStrokeColor(RULE)
        canvas.setLineWidth(0.5)
        canvas.line(MARGIN, 0.55 * inch, PAGE_W - MARGIN, 0.55 * inch)
        canvas.setFont("Helvetica", 6.8)
        canvas.setFillColor(GREY)
        canvas.drawString(MARGIN, 0.40 * inch,
                          f"{plan['abbreviation']} year in review. Compiled from the plan's public "
                          "board documents and annual reports; figures as reported there.")
        canvas.drawRightString(PAGE_W - MARGIN, 0.40 * inch, f"Page {doc.page}")
        canvas.restoreState()

    buf = io.BytesIO()
    doc = BaseDocTemplate(buf, pagesize=LETTER, title=f"{plan['name']}: year in review",
                          author="Pension Plan Intelligence",
                          leftMargin=MARGIN, rightMargin=MARGIN)
    bottom = 0.7 * inch
    doc.addPageTemplates([
        PageTemplate("first", onPage=first_page, frames=[Frame(
            MARGIN, bottom, WIDTH, PAGE_H - BAND_H - 0.22 * inch - bottom,
            leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)]),
        PageTemplate("later", onPage=footer, frames=[Frame(
            MARGIN, bottom, WIDTH, PAGE_H - 0.7 * inch - bottom,
            leftPadding=0, rightPadding=0, topPadding=0, bottomPadding=0)]),
    ])
    from reportlab.platypus import NextPageTemplate
    story: list = [NextPageTemplate("later")]

    tiles = key_figures(dossier)
    if tiles:
        story += [_tiles(tiles), Spacer(1, 12)]

    for section in SECTIONS:
        text = (texts.get(section) or "").strip()
        if not text:
            continue
        table, width = None, 0.0
        if section == "performance":
            rows = performance_table(dossier)
            if len(rows) >= 2:
                width = 2.95 * inch
                table = _grid(["1-year return", "Return", "Bench.", "Year to"], rows,
                              [width * 0.34, width * 0.17, width * 0.17, width * 0.32])
        elif section == "investments":
            rows = commitments_table(dossier)
            if rows:
                width = 2.3 * inch
                table = _grid(["Commitments", "Funds", "Sized total"], rows,
                              [width * 0.46, width * 0.2, width * 0.34])
        block = [_heading(section, dossier), Spacer(1, 5)] + _prose_and_table(text, table, width)
        story += [KeepTogether(block) if section not in ("performance", "investments") else block[0]]
        if section in ("performance", "investments"):
            story += block[1:]
        story.append(Spacer(1, 8))

    story += _sources(dossier)
    doc.build(story)
    return buf.getvalue()
