"""Reading the weekly Designs journal PDF (pdfplumber).

Two sections are used:

* REGISTRATION OF DESIGNS - one small table per design with a row "Design Number | 388262-001"
  and, on the same row, an "All Views" hyperlink to that design's drawings PDF.
* COPYRIGHT PUBLICATION - a table with the columns "REGISTERED DESIGN NUMBERS" and "RENEWED ON".
"""
from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from datetime import date
from pathlib import Path

import pdfplumber

from .config import normalise_design_number

log = logging.getLogger(__name__)

REGISTRATION_HEADING = re.compile(r"REGISTRATION\s+OF\s+DESIGNS", re.I)
COPYRIGHT_HEADING = re.compile(r"COPYRIGHT\s+PUBLICATION", re.I)
DESIGN_NUMBER_ROW = re.compile(r"Design\s*Number\s*[:\-]?\s*(\d{5,7}(?:\s*-\s*\d{1,3})?)", re.I)
# the label wrapped around the value: "Design\n409098-001\nNumber" (seen in journal 49/2026)
DESIGN_NUMBER_ROW_SPLIT = re.compile(r"Design\s+(\d{5,7}(?:\s*-\s*\d{1,3})?)\s+Number", re.I)
DESIGN_NUMBER = re.compile(r"\b(\d{5,7}(?:\s*-\s*\d{1,3})?)\b")
DATE = re.compile(r"\b(\d{1,2})\s*[-/.]\s*(\d{1,2})\s*[-/.]\s*(\d{4})\b")
# Headings that end the COPYRIGHT PUBLICATION section when they appear after it
OTHER_SECTIONS = re.compile(
    r"REGISTRATION\s+OF\s+DESIGNS|RESTORATION\s+OF|CANCELLATION\s+OF|CORRIGENDUM|ERRATA|"
    r"RECTIFICATION\s+OF", re.I)


@dataclass
class DesignEntry:
    design_number: str          # normalised, always contains '-'
    raw: str                    # as printed in the PDF
    page: int                   # 1-based
    top: float = 0.0
    all_views_url: str | None = None


@dataclass
class Renewal:
    design_number: str
    raw_number: str
    renewed_on: date
    raw_date: str
    page: int


@dataclass
class ParseReport:
    pages: int = 0
    section_found: bool = False
    section_pages: list[int] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)


def _clean_number(raw: str) -> str:
    return normalise_design_number(re.sub(r"\s+", "", raw))


def parse_date_ddmmyyyy(text: str) -> date | None:
    m = DATE.search(text or "")
    if not m:
        return None
    d, mth, y = (int(g) for g in m.groups())
    try:
        return date(y, mth, d)
    except ValueError:
        return None


# ===================================================================== designs
def find_design_entries(pdf_path: Path, report: ParseReport | None = None) -> list[DesignEntry]:
    """Every 'Design Number' in REGISTRATION OF DESIGNS, with its 'All Views' link when present."""
    report = report or ParseReport()
    entries: list[DesignEntry] = []
    seen: set[str] = set()
    with pdfplumber.open(pdf_path) as pdf:
        report.pages = len(pdf.pages)
        in_section = False
        for idx, page in enumerate(pdf.pages, start=1):
            text = page.extract_text() or ""
            if not in_section and REGISTRATION_HEADING.search(text):
                in_section = True
                report.section_found = True
            if not in_section:
                continue
            page_entries = _design_numbers_on_page(page, idx)
            if page_entries:
                report.section_pages.append(idx)
            _attach_links(page, page_entries, entries[-1] if entries else None, report)
            for e in page_entries:
                if e.design_number in seen:
                    continue
                seen.add(e.design_number)
                entries.append(e)
    if not report.section_found:
        report.problems.append("heading 'REGISTRATION OF DESIGNS' not found")
    return entries


def _design_numbers_on_page(page, page_no: int) -> list[DesignEntry]:
    out: list[DesignEntry] = []
    for pattern in (DESIGN_NUMBER_ROW, DESIGN_NUMBER_ROW_SPLIT):
        try:
            matches = page.search(pattern.pattern, regex=True, case=False)
        except Exception:  # very old pdfplumber: fall back to text only
            matches = []
        for m in matches:
            mm = pattern.search(m["text"])
            if mm:
                out.append(DesignEntry(_clean_number(mm.group(1)), mm.group(1), page_no, float(m["top"])))
    out.sort(key=lambda e: e.top)
    if not out:  # text layer present but words split oddly: use the plain text
        text = page.extract_text() or ""
        hits = sorted([(mm.start(), mm.group(1)) for pat in (DESIGN_NUMBER_ROW, DESIGN_NUMBER_ROW_SPLIT)
                       for mm in pat.finditer(text)])
        for _, raw in hits:
            out.append(DesignEntry(_clean_number(raw), raw, page_no))
    if not out:  # "Design Number" and the value in separate table cells
        for table in page.extract_tables() or []:
            for row in table:
                cells = [c or "" for c in row]
                for i, c in enumerate(cells[:-1]):
                    if re.fullmatch(r"\s*Design\s*Number\s*:?\s*", c, re.I):
                        m2 = DESIGN_NUMBER.search(cells[i + 1])
                        if m2:
                            out.append(DesignEntry(_clean_number(m2.group(1)), m2.group(1), page_no))
    return out


def _attach_links(page, entries: list[DesignEntry], previous: DesignEntry | None = None,
                  report: ParseReport | None = None) -> None:
    """Give each design the 'All Views' hyperlink of its own block.

    Each design is a block that starts at its 'Design Number' row and ends where the next
    'Design Number' starts; the 'All Views' link sits inside the block (vertically centred,
    so usually well below the number). A link above the first Design Number of a page belongs
    to the last design of the previous page (a block split over a page break).
    """
    links = []
    for h in getattr(page, "hyperlinks", []) or []:
        uri = h.get("uri")
        if uri:
            links.append(((float(h.get("top", 0)) + float(h.get("bottom", 0))) / 2, uri))
    if not links:
        return
    links.sort()
    if entries and not all(e.top for e in entries):
        # positions unknown (text-only fallback): pair in reading order when the counts match
        if len(links) == len(entries):
            for e, (_, uri) in zip(entries, links):
                e.all_views_url = uri
        return
    ordered = sorted(entries, key=lambda e: e.top)
    for centre, uri in links:
        owner = None
        for e in ordered:
            if e.top - 2 <= centre:
                owner = e
            else:
                break
        if owner is None:
            owner = previous          # continuation of the last design of the previous page
        if owner is None:
            continue
        if owner.all_views_url and owner.all_views_url != uri:
            if report is not None:
                report.problems.append(f"{owner.design_number}: more than one link in its block "
                                       f"(page {page.page_number}); the first one is used")
            continue
        owner.all_views_url = uri


# ==================================================================== renewals
def find_renewals(pdf_path: Path, report: ParseReport | None = None) -> list[Renewal]:
    """Rows of the COPYRIGHT PUBLICATION table: (REGISTERED DESIGN NUMBERS, RENEWED ON)."""
    report = report or ParseReport()
    rows: list[Renewal] = []
    with pdfplumber.open(pdf_path) as pdf:
        report.pages = len(pdf.pages)
        in_section = False
        cols: tuple[int, int] | None = None
        for idx, page in enumerate(pdf.pages, start=1):
            text = page.extract_text() or ""
            stop_after = False
            if not in_section:
                m = COPYRIGHT_HEADING.search(text)
                if not m:
                    continue
                in_section = True
                report.section_found = True
                section_text = text[m.end():]
            else:
                section_text = text
            other = OTHER_SECTIONS.search(section_text)
            if other:                       # the next section starts on this page
                section_text = section_text[: other.start()]
                stop_after = True
            page_rows, cols = _renewals_from_tables(page, idx, cols)
            if not page_rows:
                page_rows = _renewals_from_text(section_text, idx)
            if page_rows:
                report.section_pages.append(idx)
                rows += page_rows
            if stop_after or (not page_rows and report.section_pages):
                break
    if not report.section_found:
        report.problems.append("heading 'COPYRIGHT PUBLICATION' not found")
    # de-duplicate (a table repeated across a page break)
    unique: dict[tuple[str, date], Renewal] = {}
    for r in rows:
        unique.setdefault((r.design_number, r.renewed_on), r)
    return list(unique.values())


def _header_columns(row: list[str]) -> tuple[int, int] | None:
    num_col = date_col = None
    for i, cell in enumerate(row):
        c = re.sub(r"\s+", " ", cell or "").upper()
        if "REGISTERED" in c and "DESIGN" in c:
            num_col = i
        elif "RENEWED" in c:
            date_col = i
    return (num_col, date_col) if num_col is not None and date_col is not None else None


def _renewals_from_tables(page, page_no: int, cols):
    out: list[Renewal] = []
    for table in page.extract_tables() or []:
        for row in table:
            cells = [(c or "").strip() for c in row]
            header = _header_columns(cells)
            if header:
                cols = header
                continue
            if not cols or max(cols) >= len(cells):
                continue
            num_cell, date_cell = cells[cols[0]], cells[cols[1]]
            d = parse_date_ddmmyyyy(date_cell)
            if not d:
                continue
            for raw in DESIGN_NUMBER.findall(num_cell):
                out.append(Renewal(_clean_number(raw), raw, d, date_cell, page_no))
    return out, cols


def _renewals_from_text(text: str, page_no: int) -> list[Renewal]:
    """Fallback when no ruled table is detected: lines '... <design no> ... <dd-mm-yyyy>'."""
    out: list[Renewal] = []
    for line in text.splitlines():
        dm = DATE.search(line)
        if not dm:
            continue
        before = line[: dm.start()]
        numbers = [n for n in DESIGN_NUMBER.findall(before) if len(re.sub(r"\D", "", n)) >= 5]
        if not numbers:
            continue
        d = parse_date_ddmmyyyy(dm.group(0))
        if not d:
            continue
        # the serial number column (1, 2, 3...) is too short to match DESIGN_NUMBER
        for raw in numbers:
            out.append(Renewal(_clean_number(raw), raw, d, dm.group(0), page_no))
    return out


def renewal_sql(r: Renewal) -> str:
    """update designs."DESIGN_DETAIL" set "RENEWED_DATE"='yyyy-mm-dd' where "DESIGN_NUM_ID"='...';"""
    num = r.design_number.replace("'", "''")
    return (f'update designs."DESIGN_DETAIL" set "RENEWED_DATE"=\'{r.renewed_on.isoformat()}\' '
            f'where "DESIGN_NUM_ID"=\'{num}\';')
