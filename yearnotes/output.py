"""Save a year note as markdown and PDF.

Into ``plan_notes/``, never ``notes/``: the app serves ``notes/`` to the
public, and these are not published.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

from insights.render import markdown_to_pdf_bytes

OUT_DIR = Path("plan_notes")


def save(plan_id: str, run_date: date, title: str, markdown: str,
         out_dir: Path = OUT_DIR) -> tuple[Path, Path]:
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = f"{plan_id}_{run_date.isoformat()}"
    md_path, pdf_path = out_dir / f"{stem}.md", out_dir / f"{stem}.pdf"
    md_path.write_text(markdown, encoding="utf-8", newline="\n")
    pdf_path.write_bytes(markdown_to_pdf_bytes(
        title, f"{run_date.day} {run_date:%B %Y}", markdown))
    return md_path, pdf_path
