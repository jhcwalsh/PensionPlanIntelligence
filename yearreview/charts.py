"""The review's charts, drawn by code from the dossier. No model, no new dependency.

Each is a reportlab ``Drawing`` the PDF places where the markdown holds a
``<!-- chart: name -->`` line. One series a chart, so one colour: the house
navy. Values are written at the bar ends, so no chart needs a legend or an
axis to be read.
"""
from __future__ import annotations

from reportlab.graphics.shapes import Drawing, Line, Rect, String
from reportlab.lib import colors

NAVY = colors.HexColor("#003366")
PALE = colors.HexColor("#9db4cc")          # a part-quarter, or a range behind its median
INK = colors.HexColor("#222222")
MUTED = colors.HexColor("#666666")
GRID = colors.HexColor("#dddddd")
WIDTH = 480
ROW = 16
LABEL_W = 170
FONT, BOLD = "Helvetica", "Helvetica-Bold"


def _frame(title: str, rows: int, note: str | None = None) -> tuple[Drawing, float]:
    height = 22 + rows * ROW + (14 if note else 4)
    d = Drawing(WIDTH, height)
    d.add(String(0, height - 10, title, fontName=BOLD, fontSize=8.5, fillColor=INK))
    if note:
        d.add(String(0, 2, note, fontName=FONT, fontSize=7, fillColor=MUTED))
    return d, height - 22


def bars(title: str, rows: list[tuple[str, float, str]], pale: set[int] = frozenset(),
         note: str | None = None) -> Drawing | None:
    """Horizontal bars: (label, value, value as printed). ``pale`` rows are tinted."""
    rows = [r for r in rows if r[1] is not None]
    if not rows:
        return None
    d, top = _frame(title, len(rows), note)
    span = WIDTH - LABEL_W - 60
    most = max(v for _, v, _ in rows) or 1
    d.add(Line(LABEL_W, top + 2, LABEL_W, top - len(rows) * ROW + 2, strokeColor=GRID))
    for n, (label, value, shown) in enumerate(rows):
        y = top - (n + 1) * ROW + 5
        w = max(1.0, span * max(value, 0) / most)
        d.add(String(LABEL_W - 6, y + 2, label[:44], fontName=FONT, fontSize=7.5,
                     fillColor=INK, textAnchor="end"))
        d.add(Rect(LABEL_W, y, w, ROW - 6, fillColor=PALE if n in pale else NAVY,
                   strokeColor=None))
        d.add(String(LABEL_W + w + 4, y + 2, shown, fontName=FONT, fontSize=7.5, fillColor=INK))
    return d


def ranges(title: str, rows: list[tuple[str, float, float, float, str]],
           note: str | None = None) -> Drawing | None:
    """Quartile range with the median marked: (label, lower, median, upper, median as printed)."""
    rows = [r for r in rows if None not in r[1:4]]
    if not rows:
        return None
    d, top = _frame(title, len(rows), note)
    span = WIDTH - LABEL_W - 60
    most = max(r[3] for r in rows) * 1.05 or 1
    x = lambda v: LABEL_W + span * max(v, 0) / most
    d.add(Line(LABEL_W, top + 2, LABEL_W, top - len(rows) * ROW + 2, strokeColor=GRID))
    for n, (label, low, mid, high, shown) in enumerate(rows):
        y = top - (n + 1) * ROW + 5
        d.add(String(LABEL_W - 6, y + 2, label[:44], fontName=FONT, fontSize=7.5,
                     fillColor=INK, textAnchor="end"))
        d.add(Rect(x(low), y + 2, x(high) - x(low), ROW - 10, fillColor=PALE, strokeColor=None))
        d.add(Rect(x(mid) - 1.5, y, 3, ROW - 6, fillColor=NAVY, strokeColor=None))
        d.add(String(x(high) + 5, y + 2, shown, fontName=FONT, fontSize=7.5, fillColor=INK))
    return d


def _pct(v) -> str:
    return f"{v:.1f}%"


def _money(millions: float) -> str:
    return f"${millions / 1000:.1f}bn" if millions >= 1000 else f"${millions:,.0f}m"


def _cap(text: str) -> str:
    return text[:1].upper() + text[1:]


def build(dossier: dict) -> dict:
    """Every chart the dossier can support, by the name the markdown asks for."""
    out = {}
    groups = dossier["returns"]["groups"]
    quotable = [g for g in groups if g["total_fund"]["quotable"]]
    out["total_fund"] = ranges(
        "Total-fund one-year return by year-end: median, with the middle half of plans shaded",
        [(f"{_cap(g['period'])} ({g['total_fund']['plans']} plans)",
          g["total_fund"].get("lower_quartile_pct"), g["total_fund"].get("median_pct"),
          g["total_fund"].get("upper_quartile_pct"), _pct(g["total_fund"]["median_pct"]))
         for g in quotable])
    best = max(groups, key=lambda g: sum(c["quotable"] for c in g["asset_classes"]), default=None)
    if best:
        classes = sorted((c for c in best["asset_classes"] if c["quotable"]),
                         key=lambda c: -c["median_pct"])
        out["asset_classes"] = bars(
            f"Median one-year return by asset class, {best['period']}",
            [(f"{c['asset_class']} ({c['plans']} plans)", c["median_pct"], _pct(c["median_pct"]))
             for c in classes])
    c = dossier["commitments"]
    out["commitments_by_class"] = bars(
        "Private-market commitments by asset class, amount stated",
        [(x["asset_class"], x["amount_millions"], _money(x["amount_millions"]))
         for x in sorted(c["by_class"], key=lambda x: -x["amount_millions"])])
    part = {n for n, x in enumerate(c["by_quarter"]) if not x["complete"]}
    out["commitments_by_quarter"] = bars(
        "Private-market commitments by quarter, amount stated",
        [(x["quarter"][:4] + " Q" + x["quarter"][5] + ("" if x["complete"] else " (part)"),
          x["amount_millions"], _money(x["amount_millions"])) for x in c["by_quarter"]],
        pale=part, note="Paler bars are quarters the twelve months only partly cover." if part else None)
    themes = dossier.get("topics", {}).get("themes", [])[:16]
    out["topics"] = bars("Plans whose board documents list the theme as a topic",
                         [(t["theme"], t["plans"], str(t["plans"])) for t in themes])
    return {k: v for k, v in out.items() if v is not None}
