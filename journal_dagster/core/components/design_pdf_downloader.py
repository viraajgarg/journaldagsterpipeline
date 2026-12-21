"""4. JournalDesignPDFDownloader

Waits for {JournalNo}.pdf (from JournalDownloader/output), then for every design in
REGISTRATION OF DESIGNS follows its 'All Views' link and saves the drawings PDF as
JournalDesignPDFDownloader/output/{designNumber}.pdf.tmp, renamed to {designNumber}.pdf
once fully written. Already-downloaded PDFs are skipped on a re-run.

The 'All Views' link (.../AllRepresentationsheetview/Pdf/Gallery?fid=..&aid=..) opens an HTML
viewer page; the PDF itself is the page's <iframe src=".../Pdf/ViewPdf?fid=..&aid=..">
(checked against the live site on 19/12/2026). A link that returns a PDF directly also works.
"""
from __future__ import annotations

import html
import re
import threading
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urljoin

import requests

from ..config import run_context, settings
from ..http_utils import looks_like_pdf, new_session, with_retries, write_atomic
from ..journal_pdf import ParseReport, find_design_entries
from ..tracking import ComponentRun, NothingToProcess

COMPONENT = "JournalDesignPDFDownloader"
VIEWER_FRAME = re.compile(r"<(?:iframe|embed|object)\b[^>]*?(?:src|data)\s*=\s*[\"']([^\"']+)[\"']", re.I)


def pdf_url(session, link: str, timeout: float, retries: int, log) -> tuple[str, str | None]:
    """The URL that returns the PDF bytes for an 'All Views' link, plus the Referer to send."""
    r = with_retries(lambda: session.get(link, timeout=timeout), retries=retries,
                     what=f"All Views page {link[:80]}", logger=log)
    if r.content[:5] == b"%PDF-":
        return link, None
    m = VIEWER_FRAME.search(r.text or "")
    if not m:
        raise ValueError(f"'All Views' page has no PDF and no viewer frame ({r.headers.get('Content-Type')})")
    return urljoin(r.url or link, html.unescape(m.group(1))), (r.url or link)


def run(run_date=None, limit: int | None = None) -> dict:
    ctx = run_context(run_date)
    cfg = settings()["design_pdf"]
    local = threading.local()

    def session():
        if not hasattr(local, "s"):
            local.s = new_session()
        return local.s

    with ComponentRun(COMPONENT, ctx, journal_no=ctx.journal_no()) as tracker:
        log = tracker.log
        pdf = ctx.journal_pdf()
        if not pdf:
            raise NothingToProcess("no journal PDF in JournalDownloader/output")
        report = ParseReport()
        entries = find_design_entries(pdf, report)
        for p in report.problems:
            tracker.warn(p)
        if limit:
            entries = entries[:limit]
        out_dir = ctx.dir(COMPONENT)
        no_link = [e.design_number for e in entries if not e.all_views_url]
        for d in no_link:
            tracker.fail(d, "no 'All Views' link found next to the Design Number")
        tracker.metric("designs_in_journal", len(entries))
        tracker.metric("designs_without_link", len(no_link))
        timeout = cfg.get("timeout_seconds", 180)

        # PDFs already handed on to JournalDesignImageExtractor (input, input/processed, input/unprocessed)
        extractor_in = ctx.root / "JournalDesignImageExtractor" / "input"
        handed_on = {p.stem for d in (extractor_in, extractor_in / "processed", extractor_in / "unprocessed")
                     if d.is_dir() for p in d.glob("*.pdf")}

        def process(entry) -> None:
            target = out_dir / f"{entry.design_number}.pdf"
            if target.exists() or entry.design_number in handed_on:
                tracker.ok(entry.design_number)
                return
            for attempt in range(1, 4):   # restart if the stream is cut off half-way
                try:
                    url, referer = pdf_url(session(), entry.all_views_url, timeout, cfg.get("retries", 4), log)
                    headers = {"Referer": referer} if referer else None
                    r = with_retries(lambda: session().get(url, timeout=timeout, stream=True, headers=headers),
                                     retries=cfg.get("retries", 4), what=f"All Views {entry.design_number}",
                                     logger=log)
                    write_atomic(target, r.iter_content(1024 * 256), validate=looks_like_pdf)
                    tracker.ok(entry.design_number)
                    return
                except (requests.ConnectionError, requests.Timeout,
                        requests.exceptions.ChunkedEncodingError) as exc:
                    if attempt == 3:
                        tracker.fail(entry.design_number, f"download failed: {exc}")
                except Exception as exc:
                    tracker.fail(entry.design_number, f"download failed: {exc}")
                    return

        with ThreadPoolExecutor(max_workers=cfg.get("workers", 4)) as pool:
            list(pool.map(process, [e for e in entries if e.all_views_url]))
        tracker.metric("pdfs_in_output", len(list(out_dir.glob("*.pdf"))))
    return tracker.summary()
