"""Run one component, or the whole chain, without Dagster (for testing and reruns by hand).

    .venv\Scripts\python scripts\run_component.py JournalDownloader --date 04/12/2026
    .venv\Scripts\python scripts\run_component.py JournalDesignsExtractor --date 04/12/2026 --limit 5
    .venv\Scripts\python scripts\run_component.py all --date 04/12/2026 --no-email
    .venv\Scripts\python scripts\run_component.py report --date 04/12/2026
"""
from __future__ import annotations

import argparse
import inspect
import json
import logging
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from journal_dagster.core.components import (  # noqa: E402
    design_image_extractor, design_pdf_downloader, designs_extractor, ingestion_processor,
    journal_downloader, renewals_extractor, secondary_images_sql,
)
from journal_dagster.core.notifier import report_and_notify  # noqa: E402

RUNNERS = {
    "JournalDownloader": journal_downloader.run,
    "JournalRenewalsExtractor": renewals_extractor.run,
    "JournalDesignsExtractor": designs_extractor.run,
    "JournalDesignPDFDownloader": design_pdf_downloader.run,
    "JournalDesignImageExtractor": design_image_extractor.run,
    "JournalIngestionProcessor": ingestion_processor.run,
    "DesignSecondaryImagesSQLGenerator": secondary_images_sql.run,
}


def call(name: str, date, limit):
    fn = RUNNERS[name]
    kwargs = {"run_date": date}
    if limit and "limit" in inspect.signature(fn).parameters:
        kwargs["limit"] = limit
    try:
        return fn(**kwargs)
    except Exception as exc:   # already logged and recorded by the component
        return {"component": name, "status": "FAILED", "error": str(exc)}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("component", choices=[*RUNNERS, "all", "report"])
    ap.add_argument("--date", help="dd/MM/yyyy (default: today in IST)")
    ap.add_argument("--limit", type=int, help="only the first N designs (extractor / PDF downloader)")
    ap.add_argument("--no-email", action="store_true")
    args = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)-7s %(message)s")

    if args.component == "report":
        print(json.dumps(report_and_notify(args.date, send=not args.no_email), indent=2))
        return 0
    if args.component != "all":
        result = call(args.component, args.date, args.limit)
        print(json.dumps({k: result.get(k) for k in ("component", "status", "succeeded_count",
                                                      "failed_count", "metrics", "error")}, indent=2, default=str))
        return 0 if result.get("status") in ("SUCCEEDED", "PARTIAL_SUCCESS", "SKIPPED") else 1

    first = call("JournalDownloader", args.date, args.limit)
    if first.get("status") in ("SUCCEEDED", "PARTIAL_SUCCESS"):
        parallel = ["JournalRenewalsExtractor", "JournalDesignsExtractor", "JournalDesignPDFDownloader"]
        with ThreadPoolExecutor(3) as pool:
            list(pool.map(lambda n: call(n, args.date, args.limit), parallel))
        call("JournalDesignImageExtractor", args.date, args.limit)
        call("JournalIngestionProcessor", args.date, args.limit)
        call("DesignSecondaryImagesSQLGenerator", args.date, args.limit)
    try:
        report_and_notify(args.date, send=not args.no_email)
    except Exception as exc:
        print(f"report e-mail failed: {exc}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
