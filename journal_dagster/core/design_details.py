"""Turning the IP India 'ViewPopupApplicationDetails' HTML into the design JSON.

The popup is a label/value table. Labels are matched loosely (case, punctuation and extra
words are ignored) so small changes in the site's wording do not break the extraction.
Every label/value pair found is also kept under "source_fields" for checking.
"""
from __future__ import annotations

import re
from datetime import datetime
from urllib.parse import urljoin

from bs4 import BeautifulSoup, Tag

# output key -> label fragments that identify it (first match wins, most specific first)
FIELD_LABELS: dict[str, list[str]] = {
    "design_num_id": ["design number", "design no", "application number", "application no"],
    "article_name": ["article name", "name of article", "article"],
    "class": ["class"],
    "journal_num": ["journal number", "journal no"],
    "journal_date": ["journal date", "date of publication", "publication date"],
    "filing_date": ["date of filing", "filing date", "date of application"],
    "applicants_detail": ["applicants detail", "applicant detail", "applicant", "proprietor"],
    "priority_detail": ["priority detail", "priority"],
}

DATE_FORMATS = ("%d/%m/%Y", "%d-%m-%Y", "%d.%m.%Y", "%Y-%m-%d", "%d %b %Y", "%d-%b-%Y", "%d %B %Y",
                "%d/%m/%Y %H:%M:%S", "%m/%d/%Y %I:%M:%S %p", "%d/%m/%Y %I:%M:%S %p")


def _norm(label: str) -> str:
    return re.sub(r"[^a-z0-9 ]+", " ", label.lower()).strip()


def _text(el) -> str:
    return re.sub(r"\s+", " ", el.get_text(" ", strip=True)).strip() if el is not None else ""


def to_iso_datetime(value: str | None) -> str | None:
    """'04/12/2026' -> '2026-12-04T00:00:00' (the API's date-time format)."""
    if not value:
        return None
    v = value.strip()
    m = re.search(r"\d{1,2}[/.-]\d{1,2}[/.-]\d{4}|\d{4}-\d{2}-\d{2}|\d{1,2}[ -][A-Za-z]{3,9}[ -]\d{4}", v)
    candidate = m.group(0) if m else v
    for fmt in DATE_FORMATS:
        try:
            return datetime.strptime(candidate, fmt).strftime("%Y-%m-%dT%H:%M:%S")
        except ValueError:
            continue
    return None


def _table_rows(table: Tag) -> list[dict]:
    """A nested table (applicants, priorities) as a list of {header: value} dicts."""
    trs = table.find_all("tr")
    if not trs:
        return []
    headers = [_text(c) for c in trs[0].find_all(["th", "td"])]
    out = []
    for tr in trs[1:]:
        cells = [_text(c) for c in tr.find_all(["td", "th"])]
        if not any(cells):
            continue
        if len(cells) == len(headers):
            out.append(dict(zip(headers, cells)))
        else:
            out.append({f"col{i + 1}": c for i, c in enumerate(cells)})
    return out


def collect_pairs(html: str) -> tuple[list[tuple[str, object]], list[str]]:
    """All (label, value) pairs in the popup. A value is text, or rows of a nested table."""
    soup = BeautifulSoup(html, "html.parser")
    pairs: list[tuple[str, object]] = []
    used_tables: set[int] = set()

    # The live popup (checked 19/12/2026): <div class="row"> with <label>Design Number: </label>
    # in one column and the value in the next <label>. Read those pairs first.
    labels = soup.find_all("label")
    for i, lab in enumerate(labels[:-1]):
        text = _text(lab)
        if text.endswith(":") and not _text(labels[i + 1]).endswith(":"):
            pairs.append((text.rstrip(":").strip(), _text(labels[i + 1])))

    for tr in soup.find_all("tr"):
        cells = tr.find_all(["th", "td"], recursive=False)
        if len(cells) < 2:
            continue
        for i in range(0, len(cells) - 1, 2):
            label = _text(cells[i]).rstrip(":").strip()
            value_cell = cells[i + 1]
            if not label or len(label) > 80:
                continue
            nested = value_cell.find("table")
            if nested is not None:
                used_tables.add(id(nested))
                pairs.append((label, _table_rows(nested)))
            else:
                pairs.append((label, _text(value_cell)))

    # A heading (e.g. "Priority Detail") followed by its own table
    for table in soup.find_all("table"):
        if id(table) in used_tables:
            continue
        prev = table.find_previous(["h1", "h2", "h3", "h4", "h5", "h6", "legend", "label", "b", "strong", "th"])
        if prev is not None and re.search(r"applicant|priority", _text(prev), re.I) and \
                not table.find_parent("table"):
            rows = _table_rows(table)
            if rows:
                pairs.append((_text(prev).rstrip(":"), rows))

    # <label>X</label><span>Y</span> and "X : Y" blocks outside tables
    for lab in soup.find_all(["label", "dt", "b", "strong"]):
        if lab.find_parent("table"):
            continue
        sib = lab.find_next_sibling()
        if sib is not None and sib.name in ("span", "dd", "div", "p", "input"):
            val = sib.get("value", "") if sib.name == "input" else _text(sib)
            if val:
                pairs.append((_text(lab).rstrip(":"), val))
    images = [img.get("src", "") for img in soup.find_all("img") if img.get("src")]
    return pairs, images


def pick(pairs, key: str):
    """Value of the first label matching the key: exact or prefix matches before 'contains'."""
    fragments = FIELD_LABELS[key]
    for test in (lambda n, f: n == f, lambda n, f: n.startswith(f), lambda n, f: f in n):
        for fragment in fragments:
            for label, value in pairs:
                if test(_norm(label), fragment) and value not in (None, "", []):
                    return value
    return None


def _split_text_entries(value: str) -> list[str]:
    parts = re.split(r"\s*(?:\n|;|\|)\s*|\s+(?=\d+\)\s)", value or "")
    return [p.strip() for p in parts if p.strip()]


def _applicants(value) -> list[dict]:
    out = []
    if isinstance(value, list):
        for row in value:
            name = address = None
            for k, v in row.items():
                nk = _norm(k)
                if name is None and ("name" in nk or nk == "applicant" or nk == "col1"):
                    name = v
                elif address is None and ("address" in nk or nk == "col2"):
                    address = v
            if name:
                out.append({"applicant_name": name, "applicant_address": address or None})
    elif isinstance(value, str) and value:
        for entry in _split_text_entries(value):
            name, _, address = entry.partition(",")
            out.append({"applicant_name": name.strip(), "applicant_address": address.strip() or None})
    return out


def _priorities(value) -> list[dict]:
    out = []
    if isinstance(value, list):
        for row in value:
            num = country = when = None
            for k, v in row.items():
                nk = _norm(k)
                if nk.startswith("sl") or nk in ("s no", "sr no", "serial no"):
                    continue                      # serial-number column
                if "date" in nk:                  # 'DATE OF FILING CONVENTION COUNTRY' is a date
                    when = v
                elif "country" in nk:
                    country = v
                elif num is None and ("number" in nk or "no" in nk.split() or nk == "col1"):
                    num = v
            if num and num.strip("- ").lower() not in ("", "na", "n a", "nil", "none"):
                out.append({"application_number": num, "country_name": country or "",
                            "date_of_filing_conversion_country": to_iso_datetime(when)})
    return out


def _date_field(pairs, key: str) -> str | None:
    v = pick(pairs, key)
    return to_iso_datetime(v) if isinstance(v, str) else None


def parse_details(html: str, design_number: str, base_url: str, image_file: str | None) -> dict:
    pairs, images = collect_pairs(html)
    applicants_raw = pick(pairs, "applicants_detail")
    priority_raw = pick(pairs, "priority_detail")
    image_src = next((urljoin(base_url, s) for s in images if not s.startswith("data:")), None)
    design_num = pick(pairs, "design_num_id")
    data = {
        "design_num_id": design_number,
        "design_number_on_site": design_num if isinstance(design_num, str) else None,
        "article_name": pick(pairs, "article_name"),
        "class": pick(pairs, "class"),
        "journal_num": pick(pairs, "journal_num"),
        "journal_date": _date_field(pairs, "journal_date"),
        "filing_date": _date_field(pairs, "filing_date"),
        "applicants_detail": applicants_raw,
        "applicants": _applicants(applicants_raw),
        "priority_detail": priority_raw,
        "priorities": _priorities(priority_raw),
        "image": image_file,
        "image_src": image_src,
        "source_fields": {label: value for label, value in pairs},
    }
    missing = [k for k in ("article_name", "class") if not data[k]]
    data["missing_fields"] = missing
    return data
