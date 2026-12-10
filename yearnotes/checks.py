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
_UNIT_WORDS = r"billion|bn|million|mn|thousand|bps|bp|basis\s+points?|percent"

# Spans that hold digits but make no numeric claim. Blanked before figures
# are read. Order matters: whole dates go before the bare-month forms.
_NOT_FIGURES = [re.compile(p, re.I) for p in (
    # Index names, and the spread written into a benchmark's name.
    r"\b(?:Russell|S&P|MSCI|Wilshire|Nasdaq|NASDAQ|FTSE|Dow\s+Jones|CRSP|HFRI|Stoxx|STOXX|Nikkei)"
    r"(?:\s+[A-Za-z]+){0,2}\s+\d{2,5}\b(?:\s?\+\s?\d+\s?(?:bps?|basis\s+points?))?",
    r"\b\d{4}-\d{2}-\d{2}\b",                                        # 2026-07-29
    rf"\b\d{{1,2}}{_ORD}?\s+{_MONTHS}\b\.?(?:,?\s+\d{{4}})?",          # 29 July 2026
    # July 29, 2026 -- but not "June 8.1%", "March 1,200" or "may 25 million",
    # where the number after the month is a figure and must be checked.
    rf"\b{_MONTHS}\b\.?\s+\d{{1,2}}{_ORD}?(?![\d%]|[.,]\d|\s?(?:{_UNIT_WORDS})\b)"
    rf"(?:,?\s+\d{{4}})?(?!\d)",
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
    r"(?P<unit>%|\s?(?:billion|bn|million|mn|m|thousand|k|bps|bp|basis\s+points?)\b)?",
    re.I)

_SCALES = {"billion": "billion", "bn": "billion", "million": "million", "mn": "million",
           "m": "million", "thousand": "thousand", "k": "thousand"}
# The dossier holds amounts in millions; a quoted passage may hold plain units.
_FACTORS = {"billion": (Decimal(1000), Decimal(10) ** 9),
            "million": (Decimal(1), Decimal(10) ** 6),
            "thousand": (Decimal("0.001"), Decimal(10) ** 3)}
# A loss or a shortfall is often written without its minus sign ("fell 3.8%",
# "trailing its benchmark by 1.87 points"). The word must come *before* the
# figure: "gained 3.8%, behind its peers" is a claim of a gain.
_DOWN = re.compile(r"\b(?:below|behind|lagg\w*|trail\w*|underperform\w*|fell|fall\w*|"
                   r"lost|loss\w*|declin\w*|down|negative|drop\w*|slip\w*|shed|"
                   r"gap|shortfall|deficit)\b", re.I)
_NEAR = 30
# ...or directly after it, as the figure's own unit: "0.31 points behind".
_DOWN_AFTER = re.compile(r"[\s-]*(?:percentage[\s-]+)?(?:points?|pts?)?\s*"
                         r"(?:behind|below|lower|short\w*|gap|deficit)\b", re.I)
# Keys whose digits are identifiers or addresses, not facts the note may state.
# "commentary" is a summary's gloss on a figure: useful for its view, but its
# own numbers are unchecked and sometimes the benchmark's, so they support nothing.
_ID_KEYS = {"document_id", "document_ids", "id", "filename", "url", "commentary",
            "period_label", "source_label", "period"}      # labels: "as of 7/31/26", "Russell 3000"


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
        unit = ("%" if unit_raw == "%"
                else "bp" if unit_raw in ("bp", "bps") or unit_raw.startswith("basis") else None)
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
                # "$1.2 billion" supports 1,200 (millions, as amounts are held),
                # never a bare 1.2 that "$1.2 million" could then borrow.
                found.add(f.value * _FACTORS[f.scale][0] if f.scale else f.value)
        elif isinstance(node, dict):
            for k, v in node.items():
                # A fact's quote was checked against the document; its
                # paraphrase was not, so only the quote supports a figure.
                if k == "text" and node.get("quote"):
                    continue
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
        if fig.scale:
            # Only at its scale: against a value held in millions, or one in
            # plain units. "$1.2 billion" is not supported by a held 1.2.
            for factor in _FACTORS[fig.scale]:
                if same(_round(v / factor, decimals), target):
                    return True
        elif same(_round(v, decimals), target):
            return True
    return False


def unmatched(text: str, dossier) -> list[str]:
    """The figures in ``text`` that nothing in the dossier supports."""
    numbers = pool(dossier)
    blanked = _blank(text)
    out = []
    for fig in figures(text):
        context = blanked[max(0, fig.position - _NEAR): fig.position]
        end = fig.position + len(fig.raw)
        if _DOWN_AFTER.match(blanked, end if blanked[fig.position:end].strip() == fig.raw else end + 1):
            context += " below"
        if not _supported(fig, numbers, context):
            out.append(fig.raw)
    return out
