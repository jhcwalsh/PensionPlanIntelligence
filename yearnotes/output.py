"""Save a year note as markdown and PDF.

Into ``plan_notes/``, never ``notes/``: the app serves ``notes/`` to the
public, and these are not published.
"""
from __future__ import annotations

from datetime import date
from pathlib import Path

from insights.render import markdown_to_pdf_bytes

from . import pdf

OUT_DIR = Path("plan_notes")


def save_rejected(plan_id: str, run_date: date, texts: dict, failures: list[str],
                  out_dir: Path = OUT_DIR) -> Path:
    """Keep a refused draft where it can be read, apart from the notes themselves."""
    folder = Path(out_dir) / "rejected"
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{plan_id}_{run_date.isoformat()}.txt"
    body = "REFUSED. Not a note. Failures:\n" + "\n".join(f"- {f}" for f in failures)
    body += "\n\n" + "\n\n".join(f"[{k}]\n{v}" for k, v in texts.items())
    path.write_text(body + "\n", encoding="utf-8", newline="\n")
    return path


def save(plan_id: str, run_date: date, title: str, markdown: str,
         out_dir: Path = OUT_DIR, dossier: dict | None = None,
         texts: dict | None = None) -> tuple[Path, Path]:
    """Write the note. With the dossier, the PDF is the designed one-to-two pager."""
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    stem = f"{plan_id}_{run_date.isoformat()}"
    md_path, pdf_path = out_dir / f"{stem}.md", out_dir / f"{stem}.pdf"
    md_path.write_text(markdown, encoding="utf-8", newline="\n")
    if dossier is not None:
        pdf_path.write_bytes(pdf.render(dossier, texts or {}, run_date))
    else:
        pdf_path.write_bytes(markdown_to_pdf_bytes(
            title, f"{run_date.day} {run_date:%B %Y}", markdown))
    return md_path, pdf_path
