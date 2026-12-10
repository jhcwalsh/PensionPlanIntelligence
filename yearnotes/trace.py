"""Trace a note's figures back to the words of its source documents.

The number check proves a figure is in the dossier. It cannot prove the
dossier is right: the first notes passed it carrying three upstream
mislabels. This is the second, slower check, for a person: for each figure in
a note, where the same digits stand in the source documents' own text, and
what is written around them. A figure found nowhere is either a total the
code worked out or something to look into.
"""
from __future__ import annotations

import re

from . import checks

_WIDTH = 90


def _needles(fig: checks.Figure) -> list[str]:
    """The ways the figure's digits might be printed in a source."""
    num = re.sub(r"[^\d.,]", "", fig.raw.split()[0] if " " in fig.raw else fig.raw).strip(".,")
    plain = num.replace(",", "")
    out = {num, plain}
    if "." in plain:
        out.add(plain.rstrip("0").rstrip("."))          # 10.50 -> 10.5
        out.add(plain + "0")                             # 10.5 -> 10.50
    elif plain.isdigit() and len(plain) > 3:
        out.add(f"{int(plain):,}")
    return [n for n in out if n]


def _find(needle: str, text: str) -> int:
    m = re.search(r"(?<![\d.,])" + re.escape(needle) + r"(?![\d]|[.,]\d)", text)
    return m.start() if m else -1


def trace(body: str, texts: dict[int, str]) -> list[dict]:
    """One row per figure: the documents it stands in and the first surroundings."""
    rows = []
    for fig in checks.figures(body):
        documents, snippet = [], ""
        for doc_id, text in texts.items():
            at = min((p for p in (_find(n, text) for n in _needles(fig)) if p >= 0), default=-1)
            if at < 0:
                continue
            documents.append(doc_id)
            if not snippet:
                snippet = " ".join(text[max(0, at - _WIDTH): at + _WIDTH].split())
        rows.append({"figure": fig.raw, "documents": documents, "snippet": snippet})
    return rows
