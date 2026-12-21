"""5. JournalDesignImageExtractor

Moves every finished {designNumber}.pdf from JournalDesignPDFDownloader/output to
JournalDesignImageExtractor/input and runs the existing pdf2image implementation (copied from
C:\\workarea\\pdf2Image\\implementation, only its paths changed) on it. View images are written
to JournalDesignImageExtractor/output as {designNumber}-{VIEW}.png|.jpg; pdf2image moves each PDF
to input/processed or input/unprocessed and writes its own log and CSV report.
"""
from __future__ import annotations

import csv
import shutil

from ..config import run_context, settings
from ..pdf2image import batch
from ..tracking import ComponentRun, NothingToProcess

COMPONENT = "JournalDesignImageExtractor"
SOURCE = "JournalDesignPDFDownloader"


def run(run_date=None) -> dict:
    ctx = run_context(run_date)
    with ComponentRun(COMPONENT, ctx, journal_no=ctx.journal_no()) as tracker:
        log = tracker.log
        src = ctx.dir(SOURCE)
        in_dir, out_dir = ctx.dir(COMPONENT, "input"), ctx.dir(COMPONENT, "output")
        moved = 0
        for pdf in sorted(src.glob("*.pdf")):          # *.pdf.tmp (still downloading) is not matched
            shutil.move(str(pdf), str(in_dir / pdf.name))
            moved += 1
        tracker.metric("pdfs_moved_to_input", moved)
        pending = sorted(in_dir.glob("*.pdf"))
        if not pending:
            raise NothingToProcess("no design PDFs to extract")
        log.info("moved %d PDF(s); %d PDF(s) waiting in %s", moved, len(pending), in_dir)

        workers = settings().get("image_extractor", {}).get("workers", 6)
        before = set(batch.LOG_DIR.glob("*_report.csv")) if batch.LOG_DIR.exists() else set()
        batch.main(["--input", str(in_dir), "--output", str(out_dir), "--workers", str(workers)])

        reports = sorted(set(batch.LOG_DIR.glob("*_report.csv")) - before)
        if reports:
            with open(reports[-1], newline="", encoding="utf-8") as fh:
                for row in csv.DictReader(fh):
                    if row["status"] == "OK":
                        tracker.ok(row["design"])
                    else:
                        tracker.fail(row["design"], row.get("error") or "no view images found")
            tracker.metric("pdf2image_report", str(reports[-1]))
        tracker.metric("images_in_output", sum(1 for p in out_dir.iterdir() if p.suffix.lower() in (".png", ".jpg")))
    return tracker.summary()
