"""3. JournalDesignsExtractor

For every 'Design Number' in REGISTRATION OF DESIGNS ('-001' appended when there is no '-'):
 a) GET .../GetCaptchaImage?application_number={designNumber} and save the image as
    {designNumber}.jpg|.png in JournalDesignsExtractor/output/
 b) only if a) worked: POST .../ViewPopupApplicationDetails (APPLICATION_NUMBER={designNumber}),
    4 retries on failure, and save the extracted fields as {designNumber}.json.

The JSON is written last (via .tmp + rename), so a JSON file always has its image next to it;
JournalIngestionProcessor relies on that pair. Designs whose JSON already exists are skipped,
so a re-run only fetches what is missing.
"""
from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from ..config import run_context, settings
from ..design_details import parse_details
from ..http_utils import new_session, with_retries, write_atomic
from ..journal_pdf import ParseReport, find_design_entries
from ..tracking import ComponentRun, NothingToProcess

COMPONENT = "JournalDesignsExtractor"

MAGIC = [(b"\x89PNG\r\n\x1a\n", "png"), (b"\xff\xd8\xff", "jpg"), (b"GIF8", "gif"), (b"BM", "bmp"),
         (b"RIFF", "webp")]


def image_extension(content: bytes, content_type: str | None) -> str | None:
    for magic, ext in MAGIC:
        if content.startswith(magic):
            return ext
    ct = (content_type or "").lower()
    if "png" in ct:
        return "png"
    if "jpeg" in ct or "jpg" in ct:
        return "jpg"
    return None


def existing_image(out_dir: Path, design: str) -> Path | None:
    for ext in ("jpg", "png", "gif", "bmp", "webp"):
        p = out_dir / f"{design}.{ext}"
        if p.exists():
            return p
    return None


def run(run_date=None, limit: int | None = None) -> dict:
    ctx = run_context(run_date)
    cfg = settings()["design_search"]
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
        tracker.metric("designs_in_journal", len(entries))
        log.info("%d design number(s) in REGISTRATION OF DESIGNS", len(entries))
        out_dir = ctx.dir(COMPONENT)
        timeout = cfg.get("timeout_seconds", 60)

        ledger = ctx.status_dir / "ingested.txt"
        ingested = set(ledger.read_text(encoding="utf-8").split()) if ledger.exists() else set()

        def process(design: str) -> None:
            if design in ingested:          # already in the database from an earlier run of this date
                tracker.ok(design)
                return
            json_path = out_dir / f"{design}.json"
            if json_path.exists() and existing_image(out_dir, design):
                tracker.ok(design)
                return
            # a) image
            try:
                url = cfg["image_url"].format(designNumber=design)
                r = with_retries(lambda: session().get(url, timeout=timeout), retries=cfg.get("image_retries", 2),
                                 what=f"image {design}", logger=log)
                ext = image_extension(r.content, r.headers.get("Content-Type"))
                if not ext or len(r.content) < 100:
                    raise ValueError(f"response is not an image ({r.headers.get('Content-Type')}, "
                                     f"{len(r.content)} bytes)")
                image = write_atomic(out_dir / f"{design}.{ext}", [r.content])
            except Exception as exc:
                tracker.fail(design, f"image download failed: {exc}")
                return
            # b) details, 4 retries
            try:
                def post():
                    return session().post(cfg["details_url"], data={"APPLICATION_NUMBER": design},
                                          timeout=timeout)
                r = with_retries(post, retries=cfg.get("details_retries", 4), what=f"details {design}",
                                 logger=log)
                data = parse_details(r.text, design, cfg["details_url"], image.name)
                if data["missing_fields"]:
                    tracker.warn(f"{design}: fields not found in the details page: {data['missing_fields']}")
                    (out_dir / f"{design}.details.html").write_text(r.text, encoding="utf-8")
                write_atomic(json_path, [json.dumps(data, indent=2, ensure_ascii=False).encode("utf-8")])
                tracker.ok(design)
            except Exception as exc:
                tracker.fail(design, f"details failed: {exc}")
            finally:
                time.sleep(cfg.get("pause_between_designs_seconds", 1))

        designs = [e.design_number for e in entries]
        with ThreadPoolExecutor(max_workers=cfg.get("workers", 4)) as pool:
            list(pool.map(process, designs))
        tracker.metric("json_written", len(list(out_dir.glob("*.json"))))
    return tracker.summary()
