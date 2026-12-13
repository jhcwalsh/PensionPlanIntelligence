"""Write the corpus-wide year review, check it, and lay it out.

The writer is asked only for prose, section by section. Every table, the
headings, the coverage line and the method note are laid down by code from
the same dossier, so the figures a reader will look up are never in the
model's hands.

Each section's prose passes the plan notes' number check against the dossier
(``yearnotes.checks``). A section that fails is asked for once more with the
unsupported figures named; one that fails again is left out, tables and all
other sections standing. A figure nobody can trace is never printed.

Two paid steps. Sonnet shortlists the facts, because a year of minutes across
140 plans is thousands of items and the writer needs the fifty that matter.
Opus writes.
"""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal

import costs
from summarizer import MODEL_SONNET, message_text
from yearnotes import checks

MODEL_WRITE = "claude-opus-5"
MODEL_PICK = MODEL_SONNET
OPERATION = "year_review"
SECTIONS = ("headline", "total_fund", "asset_classes", "commitments",
            "policy", "people", "governance", "watch")
HEADINGS = {"headline": "The year in brief", "total_fund": "Total-fund returns",
            "asset_classes": "Returns by asset class", "commitments": "Private-market commitments",
            "policy": "Policy and allocation changes", "people": "People",
            "governance": "Funding, assumptions and governance", "watch": "What to watch"}
FACT_SECTION = {"ips": "policy", "staffing": "people", "other": "governance"}
SECTION_WORDS = 220
PICK_CHUNK = 300            # facts per shortlisting call
PICK_KEEP = 45              # facts per category that reach the writer

_PICK_SYSTEM = """\
You are shortlisting facts for an annual review of US public pension funds,
read by investment professionals. Each line is one fact from one fund's board
minutes: [ref] FUND date: fact.

Choose the facts that matter most across the industry: changes to target
asset allocation or policy benchmarks, changes to the assumed rate of return,
chief investment officer and executive director moves, consultant, custodian
or actuary changes, large funding or contribution decisions, legislation and
litigation. Prefer facts that show a pattern across several funds, and facts
from large funds. Leave out routine appointments, re-elections of officers
and anything procedural.

Answer with a JSON list of the chosen ref numbers and nothing else."""

_WRITE_SYSTEM = """\
You write the annual review of US public pension funds for an investment
professional who knows the industry. You are given a dossier in JSON. It is
the only source you may use.

Rules:
- Use only facts and figures that are in the dossier. No background
  knowledge, and no account of markets or motives the dossier does not state.
- Do no arithmetic. Do not add, subtract, average, count or compare by
  subtraction. Every total, median and count you may use is already in the
  dossier; if a figure is not there, leave it out. Copy figures as given; you
  may round them.
- Always say how many plans a statistic rests on, and which twelve months it
  covers. Never combine or compare figures from different year-ends as if
  they were the same period.
- Do not use a return statistic marked "quotable": false.
- Say "the plans we track" or "reporting plans", never "all US plans": this
  is a sample, and its size is in the dossier.
- Name funds when citing a fact, as the dossier names them.
- Plain declarative prose in full sentences. No bullet points, no headings,
  no bold, no tables, no document ids or ref numbers.
- Never say what is missing or unavailable. If a section has nothing worth
  saying, return an empty string for it.
- "watch" looks ahead: decisions the dossier shows are pending or scheduled.
  No forecasts of markets.

Answer with one JSON object and nothing else. Its keys are the section names
you are asked for; each value is that section's prose."""


@dataclass
class Result:
    markdown: str
    texts: dict = field(default_factory=dict)
    dropped: dict = field(default_factory=dict)     # section -> its unsupported figures
    cost: Decimal = Decimal(0)


def _mock() -> bool:
    return os.environ.get("LLM_MODE") == "mock"


def _parse_refs(raw: str) -> list[int]:
    start, end = raw.find("["), raw.rfind("]")
    if start < 0 or end < start:
        return []
    try:
        data = json.loads(raw[start:end + 1])
    except ValueError:
        return []
    return [x for x in data if isinstance(x, int)] if isinstance(data, list) else []


def _pick(client, items: list[dict], keep: int) -> tuple[list[int], Decimal]:
    lines = "\n".join(f"[{i['ref']}] {i['plan']} {i['date']}: {i['text']}" for i in items)
    with costs.track(OPERATION + ":shortlist"):
        message = client.messages.create(
            model=MODEL_PICK, max_tokens=2000, thinking={"type": "disabled"},
            system=_PICK_SYSTEM,
            messages=[{"role": "user", "content": f"Choose at most {keep}.\n\n{lines}"}])
    return _parse_refs(message_text(message)), costs.cost_usd(MODEL_PICK, message.usage)


def shortlist(client, dossier: dict) -> tuple[dict, Decimal]:
    """The dossier with each fact category cut to what the writer should see."""
    cost = Decimal(0)
    facts = {}
    for cat, block in dossier["facts"].items():
        if not isinstance(block, dict):
            facts[cat] = block
            continue
        items = block["items"]
        if len(items) > PICK_KEEP and not _mock():
            by_ref = {i["ref"]: i for i in items}
            chosen: list[int] = []
            parts = [items[n:n + PICK_CHUNK] for n in range(0, len(items), PICK_CHUNK)]
            for part in parts:
                refs, spent = _pick(client, part, PICK_KEEP)
                cost += spent
                chosen += [r for r in refs if r in by_ref]
            if len(parts) > 1 and len(chosen) > PICK_KEEP:
                refs, spent = _pick(client, [by_ref[r] for r in chosen], PICK_KEEP)
                cost += spent
                chosen = [r for r in refs if r in by_ref] or chosen
            # Nothing chosen means the answer did not parse; the newest will do.
            keep = set(chosen[:PICK_KEEP]) or {i["ref"] for i in items[:PICK_KEEP]}
            items = [i for i in items if i["ref"] in keep]
        else:
            items = items[:PICK_KEEP]
        facts[cat] = {**block, "items": items}
    return {**dossier, "facts": facts}, cost


def wanted(dossier: dict) -> list[str]:
    """The sections that have something behind them."""
    has = {"total_fund": bool(dossier["returns"]["groups"]),
           "asset_classes": any(c["quotable"] for g in dossier["returns"]["groups"]
                                for c in g["asset_classes"]),
           "commitments": bool(dossier["commitments"]["total"]["commitments"])}
    for cat, section in FACT_SECTION.items():
        has[section] = bool(dossier["facts"][cat]["items"])
    has["headline"] = any(has.values())
    has["watch"] = any(has[s] for s in FACT_SECTION.values())
    return [s for s in SECTIONS if has.get(s)]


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


def write(client, dossier: dict, sections: list[str],
          feedback: str | None = None) -> tuple[dict[str, str], Decimal]:
    if _mock():
        return {s: f"Mock text for {HEADINGS[s]}." for s in sections}, Decimal(0)
    prompt = (f"Write these sections: {', '.join(sections)}. At most {SECTION_WORDS} words "
              f"each; \"headline\" at most 120.\n\n")
    if feedback:
        prompt += feedback + "\n\n"
    prompt += "DOSSIER:\n" + json.dumps(dossier, ensure_ascii=False)
    with costs.track(OPERATION + ":write"):
        message = client.messages.create(
            model=MODEL_WRITE, max_tokens=16384,
            thinking={"type": "adaptive"}, output_config={"effort": "medium"},
            system=_WRITE_SYSTEM, messages=[{"role": "user", "content": prompt}])
    return parse_sections(message_text(message)), costs.cost_usd(MODEL_WRITE, message.usage)


def failures(dossier: dict, texts: dict[str, str]) -> dict[str, list[str]]:
    """Per section, the figures nothing in the dossier supports, and overruns."""
    out = {}
    for section, text in texts.items():
        bad = checks.unmatched(text, dossier)
        if checks.word_count(text) > SECTION_WORDS * 1.25:
            bad.append(f"over {SECTION_WORDS} words")
        if bad:
            out[section] = bad
    return out


def compose(client, dossier: dict, run_date: date) -> Result:
    """Shortlist, write, check, retry the failures once, lay out what passed."""
    short, cost = shortlist(client, dossier)
    sections = wanted(short)
    texts, spent = write(client, short, sections)
    cost += spent
    bad = failures(short, texts)
    if bad:
        feedback = ("An earlier draft of these sections was refused. These figures are not in "
                    "the dossier, or the section ran long: "
                    + "; ".join(f"{s}: {', '.join(v)}" for s, v in bad.items())
                    + ". Rewrite them using only figures the dossier holds.")
        again, spent = write(client, short, list(bad), feedback)
        cost += spent
        for section in bad:
            if section in again:
                texts[section] = again[section]
            else:
                texts.pop(section, None)
        bad = failures(short, {s: texts[s] for s in bad if s in texts})
        for section in bad:
            del texts[section]
    return Result(assemble(short, texts, run_date), texts, bad, cost)


# ---- layout: everything below is code, no model


def _pct(value) -> str:
    return "" if value is None else f"{value:.1f}%"


def _bn(millions: float) -> str:
    return f"${millions / 1000:.1f}bn" if millions >= 1000 else f"${millions:,.0f}m"


def _cap(text: str) -> str:
    return text[:1].upper() + text[1:]           # str.capitalize would lowercase "June"


def _table(header: list[str], rows: list[list]) -> str:
    lines = ["| " + " | ".join(header) + " |", "|" + "---|" * len(header)]
    lines += ["| " + " | ".join(str(c) for c in row) + " |" for row in rows]
    return "\n".join(lines)


def _long(day: str) -> str:
    d = date.fromisoformat(day)
    return f"{d.day} {d:%B %Y}"


def title(dossier: dict) -> str:
    return f"US public pension funds: {dossier['window']['end'][:4]} in review"


def total_fund_table(dossier: dict) -> str:
    rows = [[_cap(g["period"]), g["total_fund"]["plans"],
             _pct(g["total_fund"].get("median_pct")),
             _pct(g["total_fund"].get("lower_quartile_pct")),
             _pct(g["total_fund"].get("upper_quartile_pct")),
             *[_pct(next((h.get("median_pct") for h in g["longer_horizons"]
                          if h["horizon"] == key and h["quotable"]), None))
               for key in ("3y", "5y", "10y")]]
            for g in dossier["returns"]["groups"] if g["total_fund"]["quotable"]]
    if not rows:
        return ""
    return _table(["One-year return", "Plans", "Median", "Lower quartile", "Upper quartile",
                   "3-year median", "5-year median", "10-year median"], rows)


def asset_class_tables(dossier: dict) -> str:
    out = []
    for g in dossier["returns"]["groups"]:
        rows = [[c["asset_class"], c["plans"], _pct(c.get("median_pct")),
                 _pct(c.get("lower_quartile_pct")), _pct(c.get("upper_quartile_pct"))]
                for c in g["asset_classes"] if c["quotable"]]
        if rows:
            out.append(f"**{_cap(g['period'])}**\n\n" + _table(
                ["Asset class", "Plans", "Median", "Lower quartile", "Upper quartile"], rows))
    return "\n\n".join(out)


def commitment_tables(dossier: dict) -> str:
    c = dossier["commitments"]
    if not c["total"]["commitments"]:
        return ""
    money = lambda x: [x["commitments"], x["plans"], _bn(x["amount_millions"])]
    out = [_table(["Asset class", "Commitments", "Plans", "Amount stated"],
                  [[x["asset_class"], *money(x)] for x in c["by_class"]]
                  + [["All", *money(c["total"])]]),
           _table(["Quarter", "Commitments", "Plans", "Amount stated"],
                  [[x["quarter"] + ("" if x["complete"] else " (part)"), *money(x)]
                   for x in c["by_quarter"]])]
    if c["top_managers"]:
        out.append(_table(["Manager", "Plans committing", "Commitments", "Amount stated"],
                          [[x["manager"], x["plans"], x["commitments"], _bn(x["amount_millions"])]
                           for x in c["top_managers"]]))
    if c["most_shared_funds"]:
        out.append(_table(["Fund", "Plans", "Amount stated", "Committed by"],
                          [[x["fund"], x["plans"], _bn(x["amount_millions"]),
                            ", ".join(x["holders"])] for x in c["most_shared_funds"]]))
    if c["largest"]:
        out.append("**Largest single commitments**\n\n" + _table(
            ["Plan", "Fund", "Asset class", "Amount"],
            [[x["plan"], x["fund"], x["asset_class"], _bn(x["amount_millions"])]
             for x in c["largest"]]))
    return "\n\n".join(out)


def method(dossier: dict) -> str:
    cov, rets = dossier["coverage"], dossier["returns"]
    facts = dossier["facts"]
    return (
        f"This review covers {_long(dossier['window']['start'])} to "
        f"{_long(dossier['window']['end'])} and draws on {cov['board_documents']:,} board "
        f"documents from {cov['plans_with_board_documents']} of the {cov['plans_tracked']} plans "
        f"tracked. It is a sample of what those plans published, not a census.\n\n"
        f"Returns are each plan's own reported one-year figure, grouped by the date the year "
        f"ends; years ending on different dates are never pooled. A statistic is shown only "
        f"when at least {rets['min_plans_to_quote']} plans stand behind it. Medians and "
        f"quartiles are used, and no best or worst plan is named, because a misfiled figure "
        f"moves an extreme and barely moves a median. "
        f"{rets['rows_dropped_as_implausible_or_mislabelled']} figures were set aside as "
        f"implausible or filed under the wrong heading.\n\n"
        f"Commitments are those a board approved and named a fund for, counted once at the "
        f"date first seen. Amounts are those the documents state; a commitment with no stated "
        f"amount is counted and adds nothing to the total. The five New York City funds "
        f"invest through one Comptroller's office and count as one plan here.\n\n"
        f"Policy, people and governance items were read from the minutes of "
        f"{facts['plans_read']} plans (from agendas and packs where a plan publishes no "
        f"minutes); each is tied to a passage quoted from the source document. "
        f"{cov['documents_awaiting_a_fact_read']} documents were still unread at the time of "
        f"writing.")


def assemble(dossier: dict, texts: dict[str, str], run_date: date) -> str:
    tables = {"total_fund": total_fund_table(dossier),
              "asset_classes": asset_class_tables(dossier),
              "commitments": commitment_tables(dossier)}
    parts = [f"# {title(dossier)}",
             f"*Twelve months to {_long(dossier['window']['end'])}. Prepared by PensionGraph "
             f"on {run_date.day} {run_date:%B %Y}.*"]
    for section in SECTIONS:
        body = [b for b in (texts.get(section), tables.get(section)) if b]
        if body:
            parts.append(f"## {HEADINGS[section]}\n\n" + "\n\n".join(body))
    parts.append("## Method and coverage\n\n" + method(dossier))
    return "\n\n".join(parts) + "\n"
