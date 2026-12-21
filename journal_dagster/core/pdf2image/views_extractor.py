"""Extract labelled views (FRONT VIEW, TOP VIEW, ...) from an 'All Views' representation PDF.

How it works, per page:
1. Find the view labels. The PDF text layer is used first; when a page has no
   usable text (scanned sheets, labels drawn as graphics) the rendered page is
   OCR'd with RapidOCR instead.
2. Each label owns a cell: the area directly above it, bounded by the label
   row above it (or the sheet header) and split half-way to its neighbours in
   the same row. Sheets that put labels above the drawings are detected and the
   cell is taken below the label instead.
3. The drawing is the ink inside the cell. It is cropped tightly and saved as
   PNG, or as the original JPEG when the cell holds exactly one embedded JPEG.

Signatures are never read: the sheet footer (novelty statement, 'Dated',
'Agent for the Applicant', the stamp, the signature itself) is cut off above
the first footer line, unlabelled ink is ignored, and embedded images that look
like signatures are masked out of every cell.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass, field
from pathlib import Path

import cv2
import numpy as np
import pymupdf

log = logging.getLogger(__name__)

VIEW_RE = re.compile(
    r"\b(PERSPECTIVE|ISOMETRIC|FRONT|REAR|BACK|RIGHT|LEFT|RHS|LHS|TOP|BOTTOM|PLAN|SIDE)"
    r"(?:\s*SIDE)?\s*VIEW\b(?:\s*[-(]?\s*(\d{1,2})\)?)?",
    re.IGNORECASE,
)
CANONICAL = {"BACK": "REAR", "PLAN": "TOP", "RHS": "RIGHT", "LHS": "LEFT"}
BOILERPLATE_RE = re.compile(
    r"NAME OF THE APPLICANT|APPLICATION NO|TOTAL SHEETS|SHEET\s*\d+\s*OF|NOVELTY|NO CLAIM|"
    r"DATED|AGENT|ATTORNEY|SIGNATURE|FOR THE APPLICANT|APPLICANT\(S\)|IN/PA|\bOF THE DESIGN|"
    r"EXTRANEOUS|MECHANISM|NUMBERS, LOGOS|^\s*\d{5,7}-\d{3}\s*$|"
    r"\d{1,2}\s+(JAN|FEB|MAR|APR|MAY|JUN|JUL|AUG|SEP|OCT|NOV|DEC)[A-Z]*\s+\d{4}",
    re.IGNORECASE,
)
HEADER_RE = re.compile(
    r"REPRESENTATION SHEET|SHEETS?\s*NO|NO\.?\s*OF\s*SHEETS|TOTAL\s*SHEETS?|SHEET\s*\d+\s*OF|"
    r"APPLICANTS?'?\s*NAME|NAME\s*OF\s*(THE\s*)?APPLICANT|APPLICATION\s*NO",
    re.IGNORECASE,
)
FOOTER_RE = re.compile(
    r"NOVELTY|NO CLAIM|DATED|AGENT|ATTORNEY|SIGNATURE|FOR THE APPLICANT|IN/PA|"
    r"^\s*\d{5,7}-\d{3}\s*$",
    re.IGNORECASE,
)


@dataclass
class Box:
    x0: float
    y0: float
    x1: float
    y1: float
    text: str = ""

    @property
    def cx(self) -> float:
        return (self.x0 + self.x1) / 2

    @property
    def cy(self) -> float:
        return (self.y0 + self.y1) / 2


@dataclass
class Label(Box):
    view: str = ""
    cell: tuple[float, float, float, float] | None = None


@dataclass
class ExtractedView:
    view: str
    page: int
    path: Path
    source: str  # "embedded" or "rendered"
    label_source: str  # "text" or "ocr"


@dataclass
class ViewExtractionResult:
    views: list[ExtractedView] = field(default_factory=list)
    skipped: list[str] = field(default_factory=list)


_ocr_engine = None
OCR_MAX_SIDE = 1024


def _ocr():
    global _ocr_engine
    if _ocr_engine is None:
        from rapidocr import RapidOCR
        logging.getLogger("RapidOCR").setLevel(logging.WARNING)
        # One ONNX thread per engine: the batch already runs one worker process per CPU slot.
        _ocr_engine = RapidOCR(params={
            "EngineConfig.onnxruntime.intra_op_num_threads": 1,
            "EngineConfig.onnxruntime.inter_op_num_threads": 1,
            "Global.use_cls": False,  # labels are horizontal; skip text-angle check
        })
    return _ocr_engine


def canonical_view(match: re.Match) -> str:
    word = match.group(1).upper()
    word = CANONICAL.get(word, word)
    name = f"{word}_VIEW"
    if match.group(2):
        name += f"_{int(match.group(2))}"
    return name


# ---------------------------------------------------------------- text lines
def _text_lines(page: pymupdf.Page) -> list[list[tuple]]:
    lines: dict[tuple[int, int], list[tuple]] = {}
    for w in page.get_text("words"):
        lines.setdefault((w[5], w[6]), []).append(w)
    return [sorted(ws, key=lambda w: w[7]) for ws in lines.values()]


def _labels_from_words(words: list[tuple], scale: float) -> list[Label]:
    """Find label matches inside one line of words; words are (x0,y0,x1,y1,text,...)."""
    joined, spans = "", []
    for w in words:
        if joined:
            joined += " "
        spans.append((len(joined), len(joined) + len(w[4]), w))
        joined += w[4]
    found = []
    for m in VIEW_RE.finditer(joined):
        covered = [w for s, e, w in spans if s < m.end() and e > m.start()]
        if not covered:
            continue
        found.append(Label(
            min(w[0] for w in covered) * scale, min(w[1] for w in covered) * scale,
            max(w[2] for w in covered) * scale, max(w[3] for w in covered) * scale,
            text=m.group(0), view=canonical_view(m),
        ))
    return found


def _ocr_lines(img: np.ndarray) -> list[list[tuple]]:
    """OCR the page; return each detected text box as a 'line' of pseudo-words."""
    # Text detection cost grows with pixel count; labels stay legible at ~1200 px.
    factor = 1.0
    if max(img.shape[:2]) > OCR_MAX_SIDE:
        factor = OCR_MAX_SIDE / max(img.shape[:2])
        img = cv2.resize(img, None, fx=factor, fy=factor, interpolation=cv2.INTER_AREA)
    result = _ocr()(img)
    lines = []
    if result is None or result.boxes is None:
        return lines
    for box, text in zip(result.boxes, result.txts):
        x0, y0 = box.min(axis=0) / factor
        x1, y1 = box.max(axis=0) / factor
        parts = text.split()
        if not parts:
            continue
        total = sum(len(p) for p in parts) + len(parts) - 1
        words, cursor = [], 0
        for p in parts:
            a = x0 + (x1 - x0) * cursor / total
            b = x0 + (x1 - x0) * (cursor + len(p)) / total
            words.append((a, y0, b, y1, p))
            cursor += len(p) + 1
        lines.append(words)
    return lines


def _header_frame_bottom(page: pymupdf.Page, header_lines: list[Box], header_bottom: float,
                         scale: float, limit: float) -> float:
    """Push the header bottom below a drawn box framing the header text (e.g. a
    bordered 'Name of the Applicant(s)' panel), so its border is not taken as ink."""
    if not header_lines:
        return header_bottom
    try:
        drawings = page.get_drawings()
    except Exception:
        return header_bottom
    for d in drawings:
        r = d.get("rect")
        if r is None or r.width * scale < 60 or r.height * scale < 20:
            continue
        x0, y0, x1, y1 = (v * scale for v in (r.x0, r.y0, r.x1, r.y1))
        if y1 > limit or y1 <= header_bottom - 2:
            continue
        if any(x0 - 4 <= b.cx <= x1 + 4 and y0 - 4 <= b.cy <= y1 + 4 for b in header_lines):
            header_bottom = max(header_bottom, y1 + 4)
    return header_bottom


def _merge_captions(labels: list[Label]) -> list[Label]:
    """One caption can name several views ('FRONT VIEW CORRESPONDS WITH REAR VIEW',
    'TOP VIEW / BOTTOM VIEW'), possibly wrapped over two lines. Such labels sit right
    next to each other and caption a single drawing: keep the first view name and
    let the merged box own the drawing. Labels of separate drawings are far apart."""
    merged: list[Label] = []
    for lab in sorted(labels, key=lambda l: (l.y0, l.x0)):
        h = max(1.0, lab.y1 - lab.y0)
        for m in merged:
            mh = max(h, m.y1 - m.y0)
            v_gap = max(0.0, max(m.y0, lab.y0) - min(m.y1, lab.y1))
            h_gap = max(0.0, max(m.x0, lab.x0) - min(m.x1, lab.x1))
            if v_gap <= 1.2 * mh and h_gap <= 2.0 * mh:
                m.x0, m.y0 = min(m.x0, lab.x0), min(m.y0, lab.y0)
                m.x1, m.y1 = max(m.x1, lab.x1), max(m.y1, lab.y1)
                m.text += " " + lab.text
                break
        else:
            merged.append(lab)
    return merged


# ------------------------------------------------------------- image helpers
def _render(page: pymupdf.Page, dpi: int) -> np.ndarray:
    pix = page.get_pixmap(dpi=dpi, colorspace=pymupdf.csRGB, alpha=False)
    return np.frombuffer(pix.samples, dtype=np.uint8).reshape(pix.h, pix.w, 3).copy()


def _ink_mask(rgb: np.ndarray) -> np.ndarray:
    gray = cv2.cvtColor(rgb, cv2.COLOR_RGB2GRAY)
    # Paper colour is the page median (pure white for digital sheets, greyer for scans);
    # anything clearly darker is ink, so faint grey line drawings are kept too.
    background = float(np.median(gray))
    thresh = float(np.clip(background - 28, 120, 235))
    return (gray < thresh).astype(np.uint8)


def _drop_frames(sub: np.ndarray) -> np.ndarray:
    """Remove rectangular frames/borders drawn around a view (ink lying on its own bbox edges)."""
    h, w = sub.shape
    count, labels, stats, _ = cv2.connectedComponentsWithStats(sub, connectivity=8)
    out = sub.copy()
    for i in range(1, count):
        x, y, cw, ch, area = stats[i]
        if cw < 0.3 * w or ch < 0.2 * h:
            continue
        comp = labels[y:y + ch, x:x + cw] == i
        edge = np.zeros_like(comp)
        e = 8
        edge[:e, :] = edge[-e:, :] = True
        edge[:, :e] = edge[:, -e:] = True
        on_edge = comp[edge].sum() / max(1, comp.sum())
        sides = sum(bool(comp[sl].any()) for sl in
                    (np.s_[:e, :], np.s_[-e:, :], np.s_[:, :e], np.s_[:, -e:]))
        if on_edge > 0.9 and sides >= 3:
            out[y:y + ch, x:x + cw][comp] = 0
    return out


def _crop_box(mask: np.ndarray, cell: tuple[int, int, int, int]) -> tuple[int, int, int, int] | None:
    """Tight box around the drawing inside a cell, ignoring specks and border lines."""
    x0, y0, x1, y1 = cell
    sub = mask[y0:y1, x0:x1]
    if sub.size == 0 or sub.sum() == 0:
        return None
    h, w = sub.shape
    sub = _drop_frames(sub)
    if sub.sum() == 0:
        return None
    merged = cv2.dilate(sub, np.ones((7, 7), np.uint8))
    count, _, stats, _ = cv2.connectedComponentsWithStats(merged, connectivity=8)
    min_area = max(40, 0.0003 * h * w)
    keep = []
    for i in range(1, count):
        cx, cy, cw, ch, area = stats[i]
        thin = cw <= 10 or ch <= 10
        spans = cw > 0.9 * w or ch > 0.9 * h
        if (thin and spans) or area < min_area:
            continue
        keep.append((cx, cy, cx + cw, cy + ch, area))
    if not keep:
        return None
    total = sum(k[4] for k in keep)
    if total < 0.0015 * h * w:
        return None
    pad = 6
    bx0 = max(0, min(k[0] for k in keep) - pad + 3)
    by0 = max(0, min(k[1] for k in keep) - pad + 3)
    bx1 = min(w, max(k[2] for k in keep) + pad - 3)
    by1 = min(h, max(k[3] for k in keep) + pad - 3)
    return x0 + bx0, y0 + by0, x0 + bx1, y0 + by1


def _signature_images(page: pymupdf.Page, footer_top_pt: float) -> list[pymupdf.Rect]:
    """Embedded images that sit in the footer or look like a small signature stamp."""
    area = page.rect.width * page.rect.height
    found = []
    for info in page.get_image_info(xrefs=True):
        r = pymupdf.Rect(info["bbox"])
        small = r.width * r.height < 0.03 * area
        if r.y0 >= footer_top_pt - 4 or (small and r.y0 > page.rect.height * 0.6):
            found.append(r)
    return found


# --------------------------------------------------------------- main logic
def _assign_cells(labels: list[Label], header_bottom: float, footer_top: float,
                  page_w: float, below: bool) -> None:
    rows: list[list[Label]] = []
    for lab in sorted(labels, key=lambda l: l.cy):
        if rows and abs(rows[-1][0].cy - lab.cy) < max(12.0, (lab.y1 - lab.y0) * 1.2):
            rows[-1].append(lab)
        else:
            rows.append([lab])
    for r_index, row in enumerate(rows):
        row.sort(key=lambda l: l.cx)
        for c_index, lab in enumerate(row):
            left = 0.0 if c_index == 0 else (row[c_index - 1].cx + lab.cx) / 2
            right = page_w if c_index == len(row) - 1 else (lab.cx + row[c_index + 1].cx) / 2
            if below:
                top = lab.y1 + 2
                nxt = rows[r_index + 1] if r_index + 1 < len(rows) else None
                bottom = min(r.y0 for r in nxt) - 2 if nxt else footer_top
            else:
                prev = rows[r_index - 1] if r_index else None
                top = max(r.y1 for r in prev) + 2 if prev else header_bottom
                bottom = lab.y0 - 2
            lab.cell = (left, top, right, bottom)


def extract_views(pdf_path: Path, out_dir: Path, design_num_id: str, dpi: int = 200) -> ViewExtractionResult:
    result = ViewExtractionResult()
    out_dir.mkdir(parents=True, exist_ok=True)
    used_names: set[str] = set()
    scale = dpi / 72.0

    with pymupdf.open(pdf_path) as doc:
        for page in doc:
            rgb = _render(page, dpi)
            h_px, w_px = rgb.shape[:2]

            text_lines = _text_lines(page)
            labels = [lab for ws in text_lines for lab in _labels_from_words(ws, scale)]
            lines_px = [Box(min(w[0] for w in ws) * scale, min(w[1] for w in ws) * scale,
                            max(w[2] for w in ws) * scale, max(w[3] for w in ws) * scale,
                            " ".join(w[4] for w in ws)) for ws in text_lines]
            label_source = "text"
            if not labels:
                ocr_lines = _ocr_lines(rgb)
                labels = [lab for ws in ocr_lines for lab in _labels_from_words(ws, 1.0)]
                lines_px += [Box(min(w[0] for w in ws), min(w[1] for w in ws),
                                 max(w[2] for w in ws), max(w[3] for w in ws),
                                 " ".join(w[4] for w in ws)) for ws in ocr_lines]
                label_source = "ocr"
            labels = _merge_captions(labels)
            if not labels:
                # Unlabelled sheet: keep its drawing (if any) as a perspective view.
                # Disclaimer / signature-only pages have no drawing left once text,
                # footer and signature images are removed, so they are skipped.
                box = _unlabelled_drawing(page, rgb, lines_px, scale)
                if box is None:
                    result.skipped.append(f"page {page.number + 1}: no view label and no drawing")
                    continue
                name = _unique(UNLABELLED_VIEW, used_names)
                stem = out_dir / f"{design_num_id}-{name}"
                embedded = [(info, pymupdf.Rect(info["bbox"])) for info in page.get_image_info(xrefs=True)]
                path, source = _save_crop(doc, page, rgb, box, scale, embedded, stem)
                result.views.append(ExtractedView(name, page.number + 1, path, source, "unlabelled"))
                log.debug("  %s page %d -> %s (%s, unlabelled)", name, page.number + 1, path.name, source)
                continue

            first_label_top = min(l.y0 for l in labels)
            last_label_bottom = max(l.y1 for l in labels)
            boiler = [b for b in lines_px if BOILERPLATE_RE.search(b.text)
                      and not VIEW_RE.search(b.text)]
            # Sheet header: applicant name, sheet numbers, etc. Read from the text layer and,
            # for headers that are part of a scanned image, by OCR of the top strip.
            header_zone = h_px * 0.25
            header_lines = [b for b in lines_px if b.y0 < header_zone and b.y1 <= first_label_top]
            # Only OCR the header strip when the text layer has no header of its own
            # (a header that is part of a scanned image); it is the slowest step.
            text_header = any(len(re.sub(r"\W", "", b.text)) >= 4 for b in header_lines)
            if label_source == "text" and not text_header:
                strip = rgb[: int(min(header_zone, first_label_top)), :]
                if strip.size:
                    for ws in _ocr_lines(strip):
                        b = Box(min(w[0] for w in ws), min(w[1] for w in ws),
                                max(w[2] for w in ws), max(w[3] for w in ws),
                                " ".join(w[4] for w in ws))
                        # OCR may also read lettering on the product itself, so deeper
                        # lines only count when they read like sheet header text.
                        if b.y0 < h_px * 0.14 or HEADER_RE.search(b.text):
                            header_lines.append(b)
            header_lines = [b for b in header_lines if not VIEW_RE.search(b.text)]
            header_bottom = max([b.y1 for b in header_lines], default=h_px * 0.04)
            # Long headers (e.g. a list of applicants) run on below the header zone:
            # follow text lines that continue directly under the header.
            above = sorted((b for b in lines_px if b.y1 <= first_label_top
                            and not VIEW_RE.search(b.text)), key=lambda b: b.y0)
            for b in above:
                if b.y0 <= header_bottom + 2.2 * max(8.0, b.y1 - b.y0) and b.y1 > header_bottom:
                    header_bottom = b.y1
            header_bottom = _header_frame_bottom(page, header_lines, header_bottom, scale,
                                                 limit=first_label_top)
            footer_top = min([b.y0 for b in lines_px if FOOTER_RE.search(b.text)
                              and b.y0 >= last_label_bottom - 2], default=h_px * 0.97)

            mask = _ink_mask(rgb)
            # Blank everything outside the drawing area and every boilerplate text line.
            mask[: int(header_bottom), :] = 0
            mask[int(footer_top):, :] = 0
            for b in boiler + labels:
                mask[max(0, int(b.y0) - 2): int(b.y1) + 3, max(0, int(b.x0) - 2): int(b.x1) + 3] = 0
            for sig in _signature_images(page, footer_top / scale):
                mask[int(sig.y0 * scale): int(sig.y1 * scale) + 1,
                     int(sig.x0 * scale): int(sig.x1 * scale) + 1] = 0

            # Decide whether labels sit under (usual) or over their drawings.
            _assign_cells(labels, header_bottom, footer_top, w_px, below=False)
            top_row = [l for l in labels if abs(l.cy - min(x.cy for x in labels)) < 15]
            above_ink = sum(int(mask[int(l.cell[1]):int(l.cell[3]), int(l.cell[0]):int(l.cell[2])].sum())
                            for l in top_row if l.cell[3] > l.cell[1])
            if above_ink < 0.002 * w_px * h_px:
                _assign_cells(labels, header_bottom, footer_top, w_px, below=True)

            embedded = [(info, pymupdf.Rect(info["bbox"])) for info in page.get_image_info(xrefs=True)]
            for lab in labels:
                cell = tuple(int(round(v)) for v in lab.cell)
                cell = (max(0, cell[0]), max(0, cell[1]), min(w_px, cell[2]), min(h_px, cell[3]))
                box = _crop_box(mask, cell) if cell[2] > cell[0] and cell[3] > cell[1] else None
                if box is None:
                    result.skipped.append(f"page {page.number + 1}: {lab.view} label has no drawing")
                    continue
                name = _unique(lab.view, used_names)
                stem = out_dir / f"{design_num_id}-{name}"
                path, source = _save_crop(doc, page, rgb, box, scale, embedded, stem)
                result.views.append(ExtractedView(name, page.number + 1, path, source, label_source))
                log.debug("  %s page %d -> %s (%s, label via %s)", name, page.number + 1,
                         path.name, source, label_source)
    return result


UNLABELLED_VIEW = "PERSPECTIVE_VIEW"


def _unique(view: str, used: set[str]) -> str:
    name, n = view, 2
    while name in used:
        name = f"{view}_{n}"
        n += 1
    used.add(name)
    return name


def _unlabelled_drawing(page: pymupdf.Page, rgb: np.ndarray, lines_px: list[Box],
                        scale: float) -> tuple[int, int, int, int] | None:
    """Drawing on a page without any view label, or None for text / signature-only pages."""
    h_px, w_px = rgb.shape[:2]
    header_lines = [b for b in lines_px
                    if b.y0 < h_px * 0.25 and (HEADER_RE.search(b.text) or b.y0 < h_px * 0.08)]
    header_bottom = max([b.y1 for b in header_lines], default=h_px * 0.04)
    for b in sorted(lines_px, key=lambda b: b.y0):
        if b.y1 > header_bottom and b.y0 <= header_bottom + 2.2 * max(8.0, b.y1 - b.y0)                 and b.y0 < h_px * 0.3:
            header_bottom = b.y1
    header_bottom = _header_frame_bottom(page, header_lines, header_bottom, scale, limit=h_px * 0.4)
    # Everything from the first footer line down (novelty text, 'Dated', agent,
    # signature) is dropped. On a disclaimer page that line is near the top.
    footer_top = min([b.y0 for b in lines_px if FOOTER_RE.search(b.text) and b.y0 > header_bottom],
                     default=h_px * 0.97)
    if footer_top - header_bottom < h_px * 0.08:
        return None
    mask = _ink_mask(rgb)
    mask[: int(header_bottom), :] = 0
    mask[int(footer_top):, :] = 0
    for b in lines_px:  # any text line: captions, names, dates
        mask[max(0, int(b.y0) - 2): int(b.y1) + 3, max(0, int(b.x0) - 2): int(b.x1) + 3] = 0
    for sig in _signature_images(page, footer_top / scale):
        mask[int(sig.y0 * scale): int(sig.y1 * scale) + 1,
             int(sig.x0 * scale): int(sig.x1 * scale) + 1] = 0
    box = _crop_box(mask, (0, int(header_bottom), w_px, int(footer_top)))
    if box is None:
        return None
    bw, bh = box[2] - box[0], box[3] - box[1]
    # A lone signature or stamp is small; a drawing is not.
    if bw * bh < 0.03 * w_px * h_px or min(bw, bh) < 0.06 * min(w_px, h_px):
        return None
    return box


def _save_crop(doc, page, rgb, box, scale, embedded, stem: Path) -> tuple[Path, str]:
    """Keep the original JPEG when the crop is exactly one embedded JPEG; else save a PNG render."""
    crop_pt = pymupdf.Rect(box[0] / scale, box[1] / scale, box[2] / scale, box[3] / scale)
    for info, rect in embedded:
        inter = rect & crop_pt
        if inter.is_empty:
            continue
        covers_crop = inter.get_area() >= 0.9 * crop_pt.get_area()
        fits_crop = rect.get_area() <= 1.15 * crop_pt.get_area()
        upright = abs(info["transform"][1]) < 1e-6 and abs(info["transform"][2]) < 1e-6
        if covers_crop and fits_crop and upright and info.get("xref"):
            img = doc.extract_image(info["xref"])
            if img and img.get("ext") in ("jpeg", "jpg") and not img.get("smask"):
                path = stem.with_name(stem.name + ".jpg")
                path.write_bytes(img["image"])
                for old in (stem.with_name(stem.name + ".png"),):
                    old.unlink(missing_ok=True)
                return path, "embedded"
    x0, y0, x1, y1 = box
    crop = rgb[y0:y1, x0:x1]
    path = stem.with_name(stem.name + ".png")
    cv2.imwrite(str(path), cv2.cvtColor(crop, cv2.COLOR_RGB2BGR))
    stem.with_name(stem.name + ".jpg").unlink(missing_ok=True)
    return path, "rendered"
