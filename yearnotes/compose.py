"""Write a year note from its dossier, check it, and refuse it if it fails.

The writer is asked only for the prose of the sections that have something
to say. Everything else is laid down by code: the title, the line saying what
the note covers, the headings, each section's "as of" date and the sources.
That keeps the things a reader relies on for orientation out of the model's
hands.

A note says what is known and nothing about what is not. A section with
nothing in it is left out, heading and all, and so is one the writer returns
empty because its items held nothing worth reporting. (Until 2026-12-10 an
empty section carried a fixed "None recorded" line; James asked for those out.)

A note is checked twice over: every figure in the writer's prose must be in
the dossier, and the body must fit the word limit. On a failure the writer is
asked once more with the failure named. A second failure means no note. A
failed check is never downgraded to a warning: a note with an unsourced figure
is worse than no note.
"""
from __future__ import annotations

import json
import os
import re
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

import costs
from summarizer import MODEL_SONNET, message_text

from . import checks

MODEL = MODEL_SONNET
OPERATION = "plan_notes:compose"
SECTIONS = ("performance", "investments", "ips", "staffing", "other")
HEADINGS = {"performance": "Performance", "investments": "New investments",
            "ips": "IPS changes", "staffing": "Staffing changes",
            "other": "Other key developments"}
_LATE_DAYS = 31

_SYSTEM = """\
You write a short "year in review" note on a US public pension plan for an
investment professional who knows the industry. You are given a dossier in
JSON. It is the only source you may use.

Rules:
- Use only facts and figures that are in the dossier. Do not add background
  knowledge, and do not characterise markets or motives the dossier does not
  state.
- Do no arithmetic. Do not add, subtract, average or count. Where a total, a
  count or a gap to benchmark is useful, the dossier already holds it; if it
  does not, leave it out. Copy figures as given; you may round them.
- Write plain declarative prose in full sentences. No bullet points, no
  headings, no bold, no document ids.
- Never say what is missing, unavailable, undisclosed, not finalised or not
  recorded, and never mention "the documents held". Say only what is known.
  If a section has nothing worth reporting, return an empty string for it.
- Performance: lead with the total fund, then the asset classes that matter
  most. Give the period each figure covers. Where a figure's date differs
  from the section's "as_of", say what date it runs to. Where a row's
  "date_known" is false its "as_of" is only a meeting date: prefer rows
  whose date is known, and if you use one give no end date for it.
  If there is no row for asset class "total", lead with the annual
  report's total-fund figure and its fiscal year if there is one, otherwise
  go straight to the asset classes. Never present an asset class's or a
  programme's return as the fund's.
  A row's "source_label" is what its document calls the thing measured.
  Where that is narrower than the asset class ("Emerging Markets" filed
  under public_equity_non_us, "Domestic Passive" under public_equity_us),
  name it as the document does; never present a slice as the whole class.
  "commentary" holds what the documents themselves say about how the
  portfolio, an asset class or a manager performed and why. Where it gives
  a view (what drove a result, what lagged, what beat or missed its
  benchmark, a manager singled out), work the most telling of it in beside
  the figure it explains, as the plan's or its consultant's view. Report
  views the documents state; add none of your own. Figures inside
  "commentary" are unchecked: take the view, not the number, and quote
  figures only from "rows".
- New investments: name the managers and funds with their amounts, grouped by
  asset class, largest first. Use the totals given. If there are too many to
  name, name the largest and say how many there were using the count given.
  A commitment with no amount is named without one and without comment
  (not "undisclosed"); never give it another fund's figure. A class total
  covers its "sized" commitments only: write "$X across N funds" with N
  the "sized" count, then name any others as further commitments. A class
  whose total is null is listed by fund name only. Never add figures up
  yourself: use only the totals given.
- IPS changes: report only an actual change to the investment policy, the
  target allocation, a policy range or a benchmark, adopted or formally
  proposed in the period. A statement of an existing limit, target or
  guideline is not a change. If the items given hold no change, return an
  empty string.
- Staffing changes: hires, departures, promotions and board changes, with
  names, roles and dates. If the items hold none, return an empty string.
- Other key developments: events and decisions of the period, the most
  consequential first. Leave out the routine and leave out standing
  descriptions of a programme. If nothing qualifies, return an empty string.
- Be specific and economical. Every sentence should carry a fact.

Answer with a JSON object and nothing else, mapping each section you are
asked for to its text.
"""


def _long(day: str) -> str:
    d = date.fromisoformat(day)
    return f"{d.day} {d:%B %Y}"


def title(dossier: dict) -> str:
    plan = dossier["plan"]
    return f"{plan['name']} ({plan['abbreviation']}): year in review"


# Sections the writer may hand back empty: their items can hold nothing
# worth reporting. Performance and investments are built from rows, so a row
# with no prose is a writer that skipped its job.
_OPTIONAL = ("ips", "staffing", "other")


def has_content(section: str, dossier: dict) -> bool:
    """Whether the dossier holds anything for this section."""
    data = dossier[section]
    if section in ("performance", "investments"):
        return bool(data["rows"])
    return bool(data["items"] or data.get("new_versions"))


def assemble(dossier: dict, texts: dict[str, str]) -> str:
    """The body: everything above the sources."""
    w = dossier["window"]
    covers = f"Covers {_long(w['start'])} to {_long(w['end'])}."
    earliest = w.get("earliest_source")
    if earliest and (date.fromisoformat(earliest) - date.fromisoformat(w["start"])).days > _LATE_DAYS:
        covers += f" Earliest source held: {_long(earliest)}."
    parts = [f"# {title(dossier)}", f"*{covers}*"]
    for section in SECTIONS:
        text = texts.get(section, "").strip()
        if not has_content(section, dossier) or (not text and section in _OPTIONAL and texts):
            continue                      # nothing to say: no heading either
        parts.append(f"## {HEADINGS[section]}")
        if dossier[section].get("as_of"):
            parts.append(f"*As of {_long(dossier[section]['as_of'])}*")
        parts.append(text)
    return "\n\n".join(p for p in parts if p) + "\n"


def sections_from_markdown(markdown: str) -> dict[str, str]:
    """The prose of each section of a saved note, to lay it out again unpaid."""
    by_heading = {v: k for k, v in HEADINGS.items()}
    out: dict[str, str] = {}
    for block in re.split(r"^## ", markdown, flags=re.M)[1:]:
        heading, _, body = block.partition("\n")
        section = by_heading.get(heading.strip())
        if section is None:
            continue                     # Sources, or anything else
        paras = [p.strip() for p in body.split("\n\n") if p.strip()]
        paras = [p for p in paras if not re.fullmatch(r"\*As of [^*]+\*", p)]
        if paras:
            out[section] = "\n\n".join(paras)
    return out


def sources_block(dossier: dict) -> str:
    if not dossier["sources"]:
        return ""
    lines = [f"- {_long(s['date']) if s['date'] else 'Undated'}: [{s['filename']}]({s['url']})"
             for s in dossier["sources"]]
    return "## Sources\n\n" + "\n".join(lines) + "\n"


def parse_sections(raw: str) -> dict[str, str]:
    start, end = raw.find("{"), raw.rfind("}")
    if start < 0 or end < start:
        return {}
    try:
        data = json.loads(raw[start:end + 1])
    except ValueError:
        return {}
    if not isinstance(data, dict):
        return {}
    return {k: v.strip() for k, v in data.items()
            if k in SECTIONS and isinstance(v, str) and v.strip()}


def _wanted(dossier: dict) -> list[str]:
    return [s for s in SECTIONS if has_content(s, dossier)]


# Models count words badly: on the first real run two notes of four came
# back about 90 words over, twice. So the writer is aimed well under the room.
_TARGET_SHARE = 0.8


# How the words are shared out when every section has something to say.
_WEIGHTS = {"performance": 35, "investments": 30, "ips": 8, "staffing": 10, "other": 17}


def section_caps(dossier: dict) -> dict[str, int]:
    """A word cap per section being written, summing to the target or less."""
    wanted = _wanted(dossier)
    room = checks.WORD_LIMIT - checks.word_count(assemble(dossier, {}))
    target = int(room * _TARGET_SHARE)
    total = sum(_WEIGHTS[s] for s in wanted) or 1
    return {s: target * _WEIGHTS[s] // total for s in wanted}


def build_prompt(dossier: dict, feedback: str | None = None) -> str:
    wanted = _wanted(dossier)
    room = checks.WORD_LIMIT - checks.word_count(assemble(dossier, {}))
    caps = "\n".join(f"- {s}: at most {n} words" for s, n in section_caps(dossier).items())
    prompt = (
        f"Write these sections: {', '.join(wanted)}.\n"
        f"Aim for about {int(room * _TARGET_SHARE)} words across all of them together. "
        f"The total must not exceed {room} words, and a note over that is thrown away, "
        f"so when in doubt cut. Keep each section inside its cap; a section with little "
        f"to report should be one or two sentences, and unused words are not carried over.\n"
        f"{caps}\n"
        f"Put the most important sentence of each section first: if the note runs long, "
        f"closing sentences are cut.\n\n"
        f"DOSSIER:\n{json.dumps(dossier, indent=1)}")
    if feedback:
        prompt += f"\n\nYour previous attempt was rejected. Fix this and answer again:\n{feedback}"
    return prompt


def write_sections(client, dossier: dict, feedback: str | None = None) -> tuple[dict[str, str], Decimal]:
    """Prose for each section that has something to say, and what it cost."""
    wanted = _wanted(dossier)
    if os.environ.get("LLM_MODE") == "mock":
        return {s: f"Mock text for {HEADINGS[s]}." for s in wanted}, Decimal(0)

    prompt = build_prompt(dossier, feedback)
    with costs.track(OPERATION):
        message = client.messages.create(
            model=MODEL, max_tokens=8192,
            thinking={"type": "adaptive"}, output_config={"effort": "medium"},
            system=_SYSTEM, messages=[{"role": "user", "content": prompt}])
    return parse_sections(message_text(message)), costs.cost_usd(MODEL, message.usage)


@dataclass
class Result:
    markdown: str | None
    failures: list[str] = field(default_factory=list)
    attempts: int = 0
    cost: Decimal = Decimal(0)
    trimmed: int = 0            # closing sentences cut by code to fit the limit
    texts: dict = field(default_factory=dict)   # the checked prose, by section


def _content_failures(dossier: dict, texts: dict[str, str]) -> list[str]:
    """Failures no trimming can cure: a missing section, an unsupported figure."""
    out = []
    missing = [HEADINGS[s] for s in _wanted(dossier)
               if not (texts.get(s) or "").strip() and s not in _OPTIONAL]
    if missing:
        out.append(f"no text was given for: {', '.join(missing)}")
    bad = checks.unmatched("\n".join(texts.values()), dossier)
    if bad:
        out.append("these figures are not in the dossier, so remove them or use the "
                   f"dossier's own figures: {', '.join(bad)}")
    return out


def _length_failure(dossier: dict, texts: dict[str, str]) -> list[str]:
    words = checks.word_count(assemble(dossier, texts))
    if words <= checks.WORD_LIMIT:
        return []
    lengths = ", ".join(f"{s} {checks.word_count(t)} words" for s, t in texts.items())
    return [f"the note is {words} words and the limit is {checks.WORD_LIMIT}; "
            f"cut {words - checks.WORD_LIMIT} words or more "
            f"(your sections ran: {lengths})"]


# A sentence ends at . ! or ? followed by space and a capital, quote or bracket.
# "U.S. equities" does not split: a lower-case letter follows.
_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z\"\u201c(])")


_ABBREVIATION = re.compile(r"(?:\b[A-Z]|\b(?:Dr|Mr|Mrs|Ms|Inc|No|St|Jr|Sr|Co|Corp|Ltd|vs|approx))\.$")


def sentences(text: str) -> list[str]:
    """Split into sentences, never inside "U.S. Equity", "Dr. Smith" or "No. 3"."""
    out: list[str] = []
    for part in _SENTENCE_END.split(text.strip()):
        if out and _ABBREVIATION.search(out[-1]):
            out[-1] += " " + part
        else:
            out.append(part)
    return out


def trim_to_limit(dossier: dict, texts: dict[str, str]) -> tuple[dict[str, str], int]:
    """Drop closing sentences, longest section first, until the body fits.

    The last resort, after the writer has been asked twice. The writer is told
    to lead each section with what matters most, so what goes is the tail. A
    section is never cut below one sentence; if the note still does not fit,
    the caller refuses it.
    """
    parts = {s: sentences(t) for s, t in texts.items()}
    removed = 0

    def joined() -> dict[str, str]:
        return {s: " ".join(p) for s, p in parts.items()}

    while checks.word_count(assemble(dossier, joined())) > checks.WORD_LIMIT:
        cuttable = [s for s, p in parts.items() if len(p) > 1]
        if not cuttable:
            break
        longest = max(cuttable, key=lambda s: checks.word_count(" ".join(parts[s])))
        parts[longest].pop()
        removed += 1
    return joined(), removed


def compose(client, dossier: dict) -> Result:
    result = Result(markdown=None)
    texts: dict[str, str] = {}
    if _wanted(dossier):
        feedback = None
        for _ in range(2):
            texts, cost = write_sections(client, dossier, feedback)
            result.attempts += 1
            result.cost += cost
            result.failures = (_content_failures(dossier, texts)
                               + _length_failure(dossier, texts))
            if not result.failures:
                break
            feedback = "\n".join(f"- {f}" for f in result.failures)
        if result.failures and not _content_failures(dossier, texts):
            # Only too long, twice. Cut closing sentences; the result is
            # checked again, and a figure can only leave a note this way.
            texts, result.trimmed = trim_to_limit(dossier, texts)
            # Both checks again: a cut sentence can take with it the loss
            # word that excused a figure's sign.
            result.failures = (_content_failures(dossier, texts)
                               + _length_failure(dossier, texts))
        result.texts = dict(texts)          # kept even when refused, for inspection
        if result.failures:
            return result
    result.texts = dict(texts)
    result.markdown = (assemble(dossier, texts) + "\n" + sources_block(dossier)).rstrip() + "\n"
    return result
