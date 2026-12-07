"""
build_pdf.py - Convert a Markdown livrable into a styled PDF.

Pipeline:  Markdown  --(python-markdown)-->  HTML + CSS  --(headless Edge/Chrome)-->  PDF

Why this approach: Pandoc + LaTeX are not installed on the Windows machine,
but Microsoft Edge (Chromium) is always present and prints HTML to PDF
with good typography, page numbers (CSS @page margin boxes) and images.

Usage (from the repository root, inside the .venv):
    python docs/build_pdf.py docs/livrable-1-manuel-installation.md
"""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

import markdown

# ---------------------------------------------------------------------------
# CSS used for every livrable (A4, page numbers, code blocks, tables, figures)
# ---------------------------------------------------------------------------
CSS = """
@page {
  size: A4;
  margin: 22mm 18mm 22mm 18mm;
  @bottom-center { content: counter(page) " / " counter(pages); font: 9pt 'Segoe UI', sans-serif; color: #666; }
  @top-right { content: "Framework Big Data - Université Centrale"; font: 8pt 'Segoe UI', sans-serif; color: #999; }
}
@page :first { @bottom-center { content: none; } @top-right { content: none; } }

body { font-family: 'Segoe UI', Calibri, Arial, sans-serif; font-size: 10.5pt; line-height: 1.5; color: #222; }
h1 { font-size: 20pt; color: #8b0000; border-bottom: 2px solid #8b0000; padding-bottom: 4px; margin-top: 0; page-break-before: always; }
h2 { font-size: 14pt; color: #8b0000; margin-top: 22px; page-break-after: avoid; }
h3 { font-size: 12pt; color: #333; margin-top: 16px; page-break-after: avoid; }
p, li { text-align: justify; }
code { font-family: Consolas, 'Courier New', monospace; font-size: 9pt; background: #f3f3f3; padding: 1px 4px; border-radius: 3px; }
pre { background: #f7f7f7; border: 1px solid #ddd; border-left: 4px solid #8b0000; padding: 8px 10px;
      font-size: 8.3pt; line-height: 1.35; white-space: pre-wrap; word-wrap: break-word; page-break-inside: auto; }
pre code { background: none; padding: 0; font-size: inherit; }
table { border-collapse: collapse; width: 100%; margin: 10px 0; font-size: 9.5pt; page-break-inside: avoid; }
th { background: #8b0000; color: white; padding: 5px 7px; text-align: left; }
td { border: 1px solid #ccc; padding: 4px 7px; vertical-align: top; }
tr:nth-child(even) td { background: #faf5f5; }
img { max-width: 100%; display: block; margin: 8px auto; border: 1px solid #ddd; }
figure { margin: 12px 0; page-break-inside: avoid; text-align: center; }
figcaption { font-size: 9pt; font-style: italic; color: #555; margin-top: 4px; }
blockquote { border-left: 4px solid #d9a0a0; background: #fcf6f6; margin: 10px 0; padding: 6px 12px; color: #444; }
.cover { text-align: center; padding-top: 50mm; page-break-after: always; }
.cover .title { font-size: 26pt; font-weight: bold; color: #8b0000; margin-top: 20px; line-height: 1.3; }
.cover .subtitle { font-size: 16pt; color: #444; margin-top: 10px; }
.cover .meta { margin-top: 60mm; font-size: 11pt; line-height: 1.9; }
.cover .uni { font-size: 13pt; font-weight: bold; color: #8b0000; }
.toc { page-break-after: always; }
.toc ul { list-style: none; padding-left: 14px; }
.toc > ul { padding-left: 0; }
.toc a { color: #222; text-decoration: none; }
.toc-title { font-size: 18pt; color: #8b0000; font-weight: bold; margin-bottom: 10px; }
"""

# Pygments style for highlighted code (the "codehilite" extension emits classes)
try:
    from pygments.formatters import HtmlFormatter
    CSS += HtmlFormatter(style="friendly").get_style_defs(".codehilite")
except ImportError:  # highlighting is optional
    pass


def find_browser() -> str:
    """Return the path of a Chromium-based browser able to print to PDF."""
    candidates = [
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        shutil.which("msedge") or "",
        shutil.which("chrome") or "",
    ]
    for c in candidates:
        if c and os.path.exists(c):
            return c
    sys.exit("No Edge/Chrome found to print the PDF.")


INCLUDE_RE = re.compile(r"^<!--\s*include:\s*(\S+)\s+(\w+)\s*-->\s*$", re.MULTILINE)


def expand_includes(md_text: str, base: Path) -> str:
    """Replace '<!-- include: ../batch/x/mapper.py python -->' by the file
    content in a fenced code block, so the report always shows the real code."""
    def repl(m):
        path = (base / m.group(1)).resolve()
        code = path.read_text(encoding="utf-8").rstrip()
        if m.group(2) == "raw":
            # Markdown inserted as-is: drop its title, demote headings one level
            lines = [l for l in code.splitlines() if not l.startswith("# ")]
            return "\n".join("#" + l if l.startswith("#") else l for l in lines)
        return f"```{m.group(2)}\n{code}\n```"
    return INCLUDE_RE.sub(repl, md_text)


def build(md_path: Path) -> Path:
    md_text = expand_includes(md_path.read_text(encoding="utf-8"), md_path.parent)

    # [TOC] in the markdown is replaced by a generated table of contents.
    html_body = markdown.markdown(
        md_text,
        extensions=["tables", "fenced_code", "codehilite", "toc", "md_in_html", "attr_list"],
        extension_configs={
            "codehilite": {"guess_lang": False},
            "toc": {"title": "Table des matières", "toc_depth": "1-2"},
        },
    )
    html_body = html_body.replace('<span class="toctitle">', '<span class="toc-title">')

    html = f"""<!DOCTYPE html>
<html lang="fr"><head><meta charset="utf-8"><title>{md_path.stem}</title>
<style>{CSS}</style></head><body>{html_body}</body></html>"""

    # The temporary HTML lives next to the .md so relative image paths resolve.
    tmp_html = md_path.with_name(f".build-{md_path.stem}.html")
    tmp_html.write_text(html, encoding="utf-8")
    pdf_path = md_path.with_suffix(".pdf")

    subprocess.run(
        [
            find_browser(), "--headless=new", "--disable-gpu",
            "--no-pdf-header-footer", "--virtual-time-budget=5000",
            f"--print-to-pdf={pdf_path.resolve()}",
            tmp_html.resolve().as_uri(),
        ],
        check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    )
    tmp_html.unlink()
    print(f"PDF written: {pdf_path} ({pdf_path.stat().st_size // 1024} KB)")
    return pdf_path


if __name__ == "__main__":
    for arg in sys.argv[1:]:
        build(Path(arg))
