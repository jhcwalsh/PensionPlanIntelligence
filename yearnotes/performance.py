"""A plan's performance rows for its year note.

Two routes, and the split is the point of the module.

An ordinary plan reads ``plan_asset_class_horizon``, the checked table the
Performance tab uses.

A New York City fund cannot. That table is keyed on (plan, asset class,
horizon, quarter), and all five city funds are filed under one plan, so a
"total fund" cell there is whichever fund's report was read last. A city fund
is instead read document by document, from the summaries and section reads of
the Comptroller reports whose filename names it.
"""
from __future__ import annotations

import json
import re
from datetime import date

from database import DocumentSectionRead, PlanAssetClassHorizon, Summary
from scripts.build_performance_view import (_NOT_A_RETURN_PERIOD, _as_float,
                                            canonical, horizon_key,
                                            load_class_map)

from . import city_funds, sources

# A section read is a targeted read of the passage holding the table; the
# summary saw only the front of the document.
_RANK = {"section_read": 1, "summary": 0}


_LABEL_DATE = re.compile(r"(?<!\d)(\d{1,2})/(\d{1,2})/(\d{4}|\d{2})(?!\d)")


_MONTHS = {m: i for i, m in enumerate(
    "jan feb mar apr may jun jul aug sep oct nov dec".split(), 1)}
_LABEL_WORDS = re.compile(
    r"\b(Jan(?:uary)?|Feb(?:ruary)?|Mar(?:ch)?|Apr(?:il)?|May|June?|July?|Aug(?:ust)?|"
    r"Sep(?:t(?:ember)?)?|Oct(?:ober)?|Nov(?:ember)?|Dec(?:ember)?)\.?"
    r"(?:\s+(\d{1,2}),)?\s+(20\d{2})\b")


def label_date(period: str | None) -> date | None:
    """The date a period label says its figure runs to ("ended 6/30/26"), if any."""
    period = period or ""
    # The last date in the label: "7/1/2025 - 6/30/2026" runs to the second.
    m = next(iter(reversed(list(_LABEL_DATE.finditer(period)))), None)
    if m:
        month, day, year = int(m.group(1)), int(m.group(2)), int(m.group(3))
        try:
            return date(year + 2000 if year < 100 else year, month, day)
        except ValueError:
            return None
    m = next(iter(reversed(list(_LABEL_WORDS.finditer(period)))), None)
    if not m:
        return None
    month, year = _MONTHS[m.group(1)[:3].lower()], int(m.group(3))
    try:
        # "March 2026" with no day means the end of that month.
        return date(year, month, int(m.group(2))) if m.group(2) else city_funds.month_end(year, month)
    except ValueError:
        return None


# The shared class mapping files some programme totals as the total fund
# ("Total Private Equity" -> total). NYSTRS's first note led with its private
# equity return as the fund's. A label that names another class is not the fund.
_OTHER_CLASS = re.compile(
    r"\b(equit(?:y|ies)|private|debt|credit|estate|cre|fixed|income|bonds?|"
    r"infrastructure|hedge|real|assets?|cash|venture|buyouts?|alternatives?|"
    r"domestic|international|global|emerging|opportunistic|lending)\b", re.I)


_IS_THE_FUND = re.compile(r"\btotal\s+(?:fund|plan|portfolio|system|assets)\b", re.I)


def names_another_class(label: str | None) -> bool:
    label = label or ""
    if _IS_THE_FUND.search(label):          # "Total Plan Assets", "Total Fund - Real Return"
        return False
    return bool(_OTHER_CLASS.search(label))


# A slice of an asset class, not the class: "Emerging Markets" is filed under
# non-US equity by the shared mapping, and NYCERS's note called its 36.86%
# the non-US return. A slice loses to the broad composite, and keeps its name.
_SEGMENT = re.compile(
    r"\b(emerging|frontier|developed|small|mid|large|micro|passive|active|growth|value|"
    r"index|enhanced|russell|msci|s&p|top\s?\d+)\b", re.I)


def is_segment(label: str | None) -> bool:
    return bool(_SEGMENT.search(label or ""))


# A benchmark's own return, filed as the fund's: NYCERS's "US equity" was the S&P 500.
_INDEX = re.compile(r"S&P|\bRussell\s+\d|\bMSCI\b|\bFTSE\b|\bBloomberg\b|\bNCREIF\b|\bHFRI\b|"
                    r"\bCPI\b|\bTreasury\b|\bT-?Bills?\b|\bbenchmark\b|\bindex\b", re.I)
_LABEL_STOP = {"total", "the", "fund", "portfolio", "of", "and", "nyc", "net", "gross", "program"}
_NUMBER = re.compile(r"\(?[-−]?\d[\d,]*\.\d+\)?")
_REACH = 320
_BENCHMARK_LINE = re.compile(r"\b(?:blend|index|benchmark|custom|russell|msci|s&p|ftse|"
                             r"bloomberg|ncreif|hfri|plus\s+\d+)\b")
_ROW_END = re.compile(r"\b(?:[a-z]{3}-\d{2}-\d{2}|\d{2}/\d{2}/\d{4})\b")
_LINE_END = re.compile(r"\b(?:[a-z]{3}-\d{2}-\d{2}|\d{2}/\d{2}/\d{4}|excess)\b")


def is_index(label: str | None) -> bool:
    return bool(_INDEX.search(label or ""))


def benchmark_printed(label: str, value: float, text: str) -> bool:
    """Whether the document prints this number below this label's row, not on it.

    A figure on the row itself is the fund's own: Fire's hedge-fund "benchmark"
    of 11.62% was its three-year return, two columns along from the 22.98%.
    """
    return printed_near_label(label, value, text, below_row=True)


def printed_near_label(label: str, value: float, text: str, reach: int = _REACH,
                       below_row: bool = False) -> bool:
    """Whether the document prints this number within reach after this label.

    The second line of defence behind the number check, which cannot see a
    figure filed under the wrong name. The summary may have rounded, so a
    printed 22.19 supports 22.2. Sign is ignored: tables print (1.20).
    """
    words = [w.lower() for w in re.findall(r"[A-Za-z]{2,}", label or "")
             if w.lower() not in _LABEL_STOP]
    if not words:
        return False
    shown = repr(abs(float(value)))
    decimals = len(shown.split(".")[1]) if "." in shown else 0
    target = round(abs(float(value)), decimals)
    low = text.lower()
    # The label's words in order, as a phrase: "private ... equity" must not
    # be pieced together from two neighbouring rows.
    phrase = re.compile(r"\W{0,12}".join(re.escape(w) for w in words))
    for seen, found in enumerate(phrase.finditer(low)):
        if seen >= 4000:
            break
        pos = found.end()
        # A benchmark's line repeats the composite's name ("Opportunistic Fixed
        # Income JPMGHY / CSFB 50/50 Blend"), and a table row ends at its
        # inception date: past either, the numbers are someone else's.
        row_end = _ROW_END.search(low, pos, pos + _REACH)
        own_row = row_end.start() if row_end else pos + _REACH
        if _BENCHMARK_LINE.search(low, pos, min(pos + 90, own_row)):
            continue
        if below_row and not row_end:
            continue                    # no row to be below: nothing vouches for it
        span = (pos, own_row)
        if below_row:
            # Only the very next line, and only if it is an index's: the text
            # carries each table twice, so the fund's own row comes round again.
            start = row_end.end()
            nxt = _LINE_END.search(low, start, start + 400)
            span = (start, nxt.start() if nxt else start + 400)
            if not _BENCHMARK_LINE.search(low, *span):
                continue
        for m in _NUMBER.finditer(low, *span):
            try:
                n = abs(float(re.sub(r"[^\d.]", "", m.group(0))))
            except ValueError:
                continue
            if round(n, decimals) == target:
                return True
    return False


def _items(payload) -> list[dict]:
    try:
        items = json.loads(payload or "[]")
    except ValueError:
        return []
    return [i for i in items if isinstance(i, dict)] if isinstance(items, list) else []


def _mislabelled_totals(session, rows: list[dict], class_map) -> set[int]:
    """Indexes of table rows marked total whose source item names another class.

    The table does not keep the source's own label, so each total row is traced
    back through its document to the item with the same return. A row that
    cannot be traced is kept.
    """
    ids = {r["document_id"] for r in rows if r["asset_class"] == "total" and r["document_id"]}
    if not ids:
        return set()
    labels: dict[int, list[tuple[float, str]]] = {}
    for query in (session.query(Summary.document_id, Summary.performance_data)
                  .filter(Summary.document_id.in_(ids)),
                  session.query(DocumentSectionRead.document_id, DocumentSectionRead.returns_json)
                  .filter(DocumentSectionRead.document_id.in_(ids))):
        for doc_id, payload in query:
            for it in _items(payload):
                raw, ret = it.get("asset_class") or "", _as_float(it.get("return_pct"))
                if ret is not None and canonical(raw, class_map) == "total":
                    labels.setdefault(doc_id, []).append((ret, raw))
    bad = set()
    for n, r in enumerate(rows):
        if r["asset_class"] != "total":
            continue
        found = [raw for ret, raw in labels.get(r["document_id"], [])
                 if abs(ret - r["return_pct"]) < 1e-9]
        if found and all(names_another_class(raw) for raw in found):
            bad.add(n)
    return bad


def _rows_from_payload(payload, class_map, as_of: date, doc_id: int, kind: str,
                       dated_doc: bool = True) -> list[dict]:
    try:
        items = json.loads(payload)
    except (TypeError, ValueError):
        return []
    if not isinstance(items, list):
        return []
    rows = []
    for it in items:
        if not isinstance(it, dict):
            continue
        period = it.get("period") or ""
        if _NOT_A_RETURN_PERIOD.search(period):
            continue
        horizon = horizon_key(period)
        asset_class = canonical(it.get("asset_class") or "", class_map)
        ret = _as_float(it.get("return_pct"))
        if not horizon or not asset_class or ret is None:
            continue
        if asset_class == "total" and names_another_class(it.get("asset_class")):
            continue
        if asset_class != "total" and is_index(it.get("asset_class")):
            continue                               # the index's return, not the fund's
        if re.fullmatch(r"\s*inception\s+date\s*", period, re.I):
            continue                               # a column of dates, read as a return
        bench = _as_float(it.get("benchmark_pct"))
        rows.append({
            "asset_class": asset_class,
            "horizon": horizon,
            "return_pct": ret,
            "benchmark_pct": bench,
            "gap_pct": None if bench is None else round(ret - bench, 2),
            "period_label": period[:64] or None,
            "source_label": (it.get("asset_class") or "").strip()[:64] or None,
            # A meeting pack reports a quarter that ended months before the
            # meeting; where the label says when, believe the label.
            "as_of": label_date(period) or as_of,
            # False when all we have is a meeting date: the figure is older
            # than that by an unknown amount, so it never displaces a figure
            # whose date is known (and is the likelier place for a mislabel).
            "date_known": dated_doc or label_date(period) is not None,
            "document_id": doc_id,
            "_kind": kind,
        })
    return rows


def _city_rows(session, source_set, class_map) -> list[dict]:
    as_of = {d.id: sources.data_as_of(d) for d in source_set.docs}
    ids = [i for i, when in as_of.items() if when is not None]
    if not ids:
        return []
    monthly = {d.id: sources.is_monthly_report(d) for d in source_set.docs}
    rows = []
    for doc_id, payload in (session.query(Summary.document_id, Summary.performance_data)
                            .filter(Summary.document_id.in_(ids))):
        rows += _rows_from_payload(payload, class_map, as_of[doc_id], doc_id, "summary",
                                   monthly[doc_id])
    for doc_id, payload in (session.query(DocumentSectionRead.document_id,
                                          DocumentSectionRead.returns_json)
                            .filter(DocumentSectionRead.document_id.in_(ids))):
        rows += _rows_from_payload(payload, class_map, as_of[doc_id], doc_id, "section_read",
                                   monthly[doc_id])
    return rows


def _table_rows(session, plan_id: str, start: date) -> list[dict]:
    q = (session.query(PlanAssetClassHorizon)
         .filter(PlanAssetClassHorizon.plan_id == plan_id,
                 PlanAssetClassHorizon.as_of_date >= start,
                 PlanAssetClassHorizon.return_pct.isnot(None)))
    return [{
        "asset_class": r.asset_class,
        "horizon": r.horizon_key,
        "return_pct": r.return_pct,
        "benchmark_pct": None,
        "gap_pct": None,
        "period_label": r.period_label,
        "source_label": None,
        "as_of": label_date(r.period_label) or r.as_of_date,
        "date_known": True,
        "document_id": r.document_id,
        "_kind": "summary",
    } for r in q]


def _rank(r: dict) -> tuple:
    return (r["date_known"], r["as_of"], not is_segment(r["source_label"]), _RANK[r["_kind"]])


def performance_rows(session, plan_id: str, source_set, start: date,
                     class_map=None) -> list[dict]:
    """One row per (asset class, horizon): the latest reading. Total first."""
    if city_funds.is_city_fund(plan_id):
        rows = _city_rows(session, source_set, class_map or load_class_map())
        # A pack's summary sometimes files a composite or a programme IRR as
        # the total fund (10.66% and 11.1% on the first real run). A total
        # figure counts only when its date is known.
        rows = [r for r in rows if r["asset_class"] != "total" or r["date_known"]]
    else:
        rows = _table_rows(session, plan_id, start)
        bad = _mislabelled_totals(session, rows, class_map or load_class_map())
        rows = [r for n, r in enumerate(rows) if n not in bad]

    best: dict[tuple, dict] = {}
    for r in rows:
        key = (r["asset_class"], r["horizon"])
        if key not in best or _rank(r) > _rank(best[key]):
            best[key] = r
    out = sorted(best.values(),
                 key=lambda r: (r["asset_class"] != "total", r["asset_class"], r["horizon"]))
    for r in out:
        del r["_kind"]
    return out
