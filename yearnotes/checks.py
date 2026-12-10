"""The two checks a year note must pass before it is saved. Pure functions.

**Number check.** Every figure in the note must be supported by a number in
the dossier, by value rather than by spelling: 8.1% matches 8.10, and
$1.2 billion matches 1,200 in a field held in millions. A figure may be
rounded to the precision the note shows it at. Nothing the writer worked out
for itself passes, because a sum or a count that is not in the dossier is not
in the pool.

What is deliberately *not* a figure: dates, years, quarters, horizons
("3-year") and digits that are part of a name ("N12"). The check exists to
catch an invented return or amount, and treating "29 July" as a claim about
the number 29 would fail every honest note.

**Word check.** A plain count of words, ignoring bare markdown markers.
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

WORD_LIMIT = 500

_MONTHS = (r"(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|"
           r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)")
_ORD = r"(?:st|nd|rd|th)"

# Spans that hold digits but make no numeric claim. Blanked before figures
# are read. Order matters: whole dates go before the bare-month forms.
_NOT_FIGURES = [re.compile(p, re.I) for p in (
    r"\b\d{4}-\d{2}-\d{2}\b",                                        # 2026-07-29
    rf"\b\d{{1,2}}{_ORD}?\s+{_MONTHS}\b\.?(?:,?\s+\d{{4}})?",          # 29 July 2026
    rf"\b{_MONTHS}\b\.?\s+\d{{1,2}}{_ORD}?(?:,?\s+\d{{4}})?(?!\d)",    # July 29, 2026
    rf"\b{_MONTHS}\b\.?\s+\d{{4}}\b",                                 # July 2026
    r"\bFY\s?\d{2,4}(?:[-/]\d{2,4})?\b",                             # FY2026, FY25-26
    r"\bfiscal(?:\s+year)?\s+\d{4}\b",
    r"\b\d{4}\s?Q[1-4]\b|\bQ[1-4]\s?\d{4}\b|\bQ[1-4]\b",              # quarters
    r"\b\d{1,2}[- ]?(?:years?|yrs?|months?|quarters?|weeks?|days?)\b",  # horizons
    rf"\b\d+{_ORD}\b",                                                # ordinals
)]

_FIGURE = re.compile(
    r"(?<![A-Za-z0-9.,])"
    r"(?P<open>\()?(?P<sign>[-−–])?(?P<dollar>\$)?"
    r"(?P<num>\d[\d,]*(?:\.\d+)?)"
    r"(?P<close>\))?"
    r"(?P<unit>%|\s?(?:billion|bn|million|mn|m|thousand|k|bps|bp)\b)?",
    re.I)

_SCALES = {"billion": "billion", "bn": "billion", "million": "million", "mn": "million",
           "m": "million", "thousand": "thousand", "k": "thousand"}
# The dossier holds amounts in millions; a quoted passage may hold plain units.
_FACTORS = {"billion": (Decimal(1000), Decimal(10) ** 9),
            "million": (Decimal(1), Decimal(10) ** 6),
            "thousand": (Decimal("0.001"), Decimal(10) ** 3)}
# A loss or a shortfall is often written without its minus sign.
_DOWN = re.compile(r"\b(?:below|behind|under|lagg\w*|trail\w*|underperform\w*|fell|fall\w*|"
                   r"lost|loss\w*|declin\w*|down|negative|drop\w*|short)\b", re.I)
_NEAR = 30
# Keys whose numbers are identifiers, not facts the note may state.
_ID_KEYS = {"document_id", "document_ids", "id"}


@dataclass(frozen=True)
class Figure:
    raw: str
    value: Decimal
    decimals: int
    scale: str | None
    unit: str | None = None       # "%", "bp", or None
    dollar: bool = False
    position: int = 0


def word_count(text: str) -> int:
    return sum(1 for token in text.split() if any(c.isalnum() for c in token))


def _blank(text: str) -> str:
    for pat in _NOT_FIGURES:
        text = pat.sub(lambda m: " " * len(m.group(0)), text)
    return text


def figures(text: str) -> list[Figure]:
    out = []
    for m in _FIGURE.finditer(_blank(text)):
        num = m.group("num").replace(",", "")
        value = Decimal(num)
        decimals = len(num.split(".")[1]) if "." in num else 0
        unit_raw = (m.group("unit") or "").strip().lower()
        scale = _SCALES.get(unit_raw)
        unit = "%" if unit_raw == "%" else "bp" if unit_raw in ("bp", "bps") else None
        bracketed = bool(m.group("open") and m.group("close"))
        if m.group("sign") or bracketed:
            value = -value
        dollar = bool(m.group("dollar"))
        # A bare four-digit year makes no claim.
        if (not dollar and not unit_raw and decimals == 0 and "," not in m.group("num")
                and 1990 <= abs(value) <= 2100):
            continue
        raw = m.group(0).strip()
        if m.group("open") and not m.group("close"):
            raw = raw.lstrip("(")
        out.append(Figure(raw, value, decimals, scale, unit, dollar, m.start()))
    return out


def pool(dossier) -> set[Decimal]:
    """Every number the dossier supports: its numeric values and the figures in its text."""
    found: set[Decimal] = set()

    def walk(node, key=None):
        if key in _ID_KEYS or node is None or isinstance(node, bool):
            return
        if isinstance(node, (int, float)):
            found.add(Decimal(str(node)))
        elif isinstance(node, str):
            for f in figures(node):
                found.add(f.value)
                if f.scale:                       # also in millions, as amounts are held
                    found.add(f.value * _FACTORS[f.scale][0])
        elif isinstance(node, dict):
            for k, v in node.items():
                walk(v, k)
        elif isinstance(node, (list, tuple, set)):
            for v in node:
                walk(v)

    walk(dossier)
    return found


def _round(value: Decimal, decimals: int) -> Decimal:
    return value.quantize(Decimal(1).scaleb(-decimals), rounding=ROUND_HALF_UP)


def _supported(fig: Figure, numbers: set[Decimal], context: str) -> bool:
    target, decimals = fig.value, fig.decimals
    if fig.unit == "bp":                          # 31 bps is 0.31 of a percentage point
        target, decimals = target / 100, decimals + 2
    signless = bool(_DOWN.search(context))
    same = (lambda a, b: abs(a) == abs(b)) if signless else (lambda a, b: a == b)

    # "257 funds" must be exactly a number we hold, not a rounding of $256.5m.
    bare_whole = decimals == 0 and not (fig.unit or fig.scale or fig.dollar)
    for v in numbers:
        if bare_whole:
            if same(v, target):
                return True
            continue
        if same(_round(v, decimals), target):
            return True
        if fig.scale:
            for factor in _FACTORS[fig.scale]:
                if same(_round(v / factor, decimals), target):
                    return True
    return False


def unmatched(text: str, dossier) -> list[str]:
    """The figures in ``text`` that nothing in the dossier supports."""
    numbers = pool(dossier)
    blanked = _blank(text)
    out = []
    for fig in figures(text):
        context = blanked[max(0, fig.position - _NEAR): fig.position + len(fig.raw) + _NEAR]
        if not _supported(fig, numbers, context):
            out.append(fig.raw)
    return out
