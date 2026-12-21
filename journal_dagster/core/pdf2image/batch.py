"""Batch view extraction: a pool of worker processes, each handling one PDF at a time.

PyMuPDF does not support use from several threads at once, so the 25 workers are
processes rather than threads (same effect: 25 PDFs in flight, one per worker).
The main process hands out PDFs, collects results and moves each finished PDF to
processed\\ or unprocessed\\.
"""

from __future__ import annotations

import argparse
import csv
import logging
import os
import re
import shutil
import sys
import time
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from datetime import datetime
from pathlib import Path

# Paths changed for the Dagster journal pipeline: today's JournalDesignImageExtractor folders.
# The pipeline passes --input/--output explicitly; these are only the defaults.
DATA_DIR = (Path(r"C:\workarea\processing") / datetime.now().strftime("%d-%m-%Y")
            / "JournalDesignImageExtractor" / "input")
OUTPUT_DIR = DATA_DIR.parent / "output"
DESIGN_RE = re.compile(r"^\d{6}-\d{3}$")
LOG_DIR = Path(__file__).resolve().parent.parent.parent.parent / "logs" / "JournalDesignImageExtractor"

log = logging.getLogger("pdf2image")


WORKER_MEMORY_GB = 0.6  # peak working set of one worker (OCR models + rendered pages)


def _available_memory_gb() -> float:
    """Free physical memory, from GlobalMemoryStatusEx on Windows (no psutil needed)."""
    try:
        import ctypes

        class MEMORYSTATUSEX(ctypes.Structure):
            _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong),
                        ("ullTotalPhys", ctypes.c_ulonglong), ("ullAvailPhys", ctypes.c_ulonglong),
                        ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                        ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong),
                        ("ullAvailExtendedVirtual", ctypes.c_ulonglong)]

        stat = MEMORYSTATUSEX()
        stat.dwLength = ctypes.sizeof(MEMORYSTATUSEX)
        ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(stat))
        return stat.ullAvailPhys / 1024 ** 3
    except Exception:
        return 0.0


def default_workers() -> int:
    """One worker per logical CPU, capped so all workers fit in free RAM.

    Each worker is single-threaded and CPU-bound, so more workers than logical CPUs
    only adds memory. Once the workers no longer fit in RAM, Windows pages them to
    disk and the CPUs sit idle waiting for the disk.
    """
    cpus = os.cpu_count() or 4
    mem = _available_memory_gb()
    by_memory = int((mem - 2.0) / WORKER_MEMORY_GB) if mem else cpus
    return max(1, min(cpus, by_memory))


# ------------------------------------------------------------------ worker side
def _init_worker() -> None:
    # Keep each process single-threaded; parallelism comes from the pool.
    for var in ("OMP_NUM_THREADS", "OPENBLAS_NUM_THREADS", "MKL_NUM_THREADS"):
        os.environ[var] = "1"
    import cv2
    cv2.setNumThreads(1)
    logging.basicConfig(level=logging.WARNING)


def process_pdf(pdf_path: str, out_dir: str) -> dict:
    """Extract every view of one PDF. Runs inside a worker process."""
    from .views_extractor import extract_views

    pdf = Path(pdf_path)
    design = pdf.stem
    started = time.perf_counter()
    res = {"design": design, "file": pdf.name, "ok": False, "views": [], "skipped": [],
           "error": "", "seconds": 0.0}
    written: list[Path] = []
    try:
        result = extract_views(pdf, Path(out_dir), design)
        written = [v.path for v in result.views]
        res["views"] = [f"{v.view}:{v.path.name}:p{v.page}:{v.label_source}" for v in result.views]
        res["skipped"] = result.skipped
        if result.views:
            res["ok"] = True
        else:
            res["error"] = "no view images found"
    except Exception as exc:  # corrupt / encrypted / unreadable PDF
        res["error"] = f"{type(exc).__name__}: {exc}"
        for p in written:
            p.unlink(missing_ok=True)
    res["seconds"] = round(time.perf_counter() - started, 2)
    return res


# -------------------------------------------------------------------- main side
def _move(pdf: Path, dest_dir: Path) -> Path:
    dest_dir.mkdir(parents=True, exist_ok=True)
    target = dest_dir / pdf.name
    if target.exists():
        target.unlink()
    shutil.move(str(pdf), str(target))
    return target


def _setup_logging(verbose: bool) -> Path:
    LOG_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    log_file = LOG_DIR / f"extract_{stamp}.log"
    fmt = logging.Formatter("%(asctime)s %(levelname)-7s %(message)s", "%H:%M:%S")
    root = logging.getLogger()
    root.setLevel(logging.DEBUG if verbose else logging.INFO)
    for h in (logging.StreamHandler(sys.stdout), logging.FileHandler(log_file, encoding="utf-8")):
        h.setFormatter(fmt)
        root.addHandler(h)
    return log_file


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Extract labelled views from design PDFs.")
    ap.add_argument("--input", type=Path, default=DATA_DIR,
                    help="folder holding <DesignNumber>.pdf files (default: today's JournalDesignImageExtractor/input)")
    ap.add_argument("--output", type=Path, default=OUTPUT_DIR,
                    help="folder for the view images (default: today's JournalDesignImageExtractor/output)")
    ap.add_argument("--workers", type=int, default=22,
                    help="parallel workers (default: one per logical CPU, limited by free RAM)")
    ap.add_argument("--limit", type=int, default=0, help="process at most N PDFs (0 = all)")
    ap.add_argument("--designs", nargs="*", default=[], help="only these design numbers")
    ap.add_argument("--no-move", action="store_true",
                    help="leave PDFs in place instead of moving them to processed/unprocessed")
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args(argv)

    in_dir: Path = args.input
    out_dir: Path = args.output or in_dir
    processed_dir, unprocessed_dir = in_dir / "processed", in_dir / "unprocessed"
    log_file = _setup_logging(args.verbose)
    auto = default_workers()
    if not args.workers:
        args.workers = auto
    elif args.workers > auto:
        log.warning("%d workers requested; this machine has %d logical CPUs and %.1f GB free RAM, "
                    "so more than %d workers will page to disk and slow the run down",
                    args.workers, os.cpu_count() or 0, _available_memory_gb(), auto)

    pdfs = sorted(p for p in in_dir.glob("*.pdf") if p.is_file())
    if args.designs:
        wanted = set(args.designs)
        pdfs = [p for p in pdfs if p.stem in wanted]
    badly_named = [p for p in pdfs if not DESIGN_RE.match(p.stem)]
    pdfs = [p for p in pdfs if DESIGN_RE.match(p.stem)]
    if args.limit:
        pdfs = pdfs[: args.limit]
    for p in badly_named:
        log.warning("skipping %s: name is not <XXXXXX-00X>.pdf", p.name)

    log.info("input %s | output %s | %d PDFs | %d workers%s", in_dir, out_dir, len(pdfs),
             args.workers, " | no-move" if args.no_move else "")
    if not pdfs:
        return 0
    out_dir.mkdir(parents=True, exist_ok=True)

    report_path = LOG_DIR / (log_file.stem + "_report.csv")
    counts = {"ok": 0, "failed": 0, "images": 0}
    started = time.perf_counter()
    with open(report_path, "w", newline="", encoding="utf-8") as fh, \
            ProcessPoolExecutor(max_workers=args.workers, initializer=_init_worker,
                                max_tasks_per_child=50) as pool:
        writer = csv.writer(fh)
        writer.writerow(["design", "status", "images", "seconds", "views", "skipped", "error", "moved_to"])
        queue = iter(pdfs)
        running: dict = {}

        def submit_next() -> bool:
            pdf = next(queue, None)
            if pdf is None:
                return False
            running[pool.submit(process_pdf, str(pdf), str(out_dir))] = pdf
            return True

        # Keep a small backlog so every worker always has its next PDF ready.
        for _ in range(args.workers * 2):
            if not submit_next():
                break
        done_count = 0
        try:
            while running:
                finished, _ = wait(running, return_when=FIRST_COMPLETED)
                for fut in finished:
                    pdf = running.pop(fut)
                    try:
                        res = fut.result()
                    except Exception as exc:  # worker crashed (e.g. MuPDF segfault)
                        res = {"design": pdf.stem, "ok": False, "views": [], "skipped": [],
                               "error": f"worker crashed: {exc}", "seconds": 0}
                    moved = ""
                    if not args.no_move:
                        moved = str(_move(pdf, processed_dir if res["ok"] else unprocessed_dir))
                    done_count += 1
                    counts["ok" if res["ok"] else "failed"] += 1
                    counts["images"] += len(res["views"])
                    status = "OK" if res["ok"] else "FAILED"
                    log.info("[%d/%d] %s %s: %d image(s) in %.1fs%s", done_count, len(pdfs), status,
                             res["design"], len(res["views"]), res["seconds"],
                             f" - {res['error']}" if res["error"] else "")
                    for line in res["views"]:
                        log.debug("    %s", line)
                    writer.writerow([res["design"], status, len(res["views"]), res["seconds"],
                                     " ".join(res["views"]), " | ".join(res["skipped"]),
                                     res["error"], moved])
                    fh.flush()
                    submit_next()
        except KeyboardInterrupt:
            log.warning("interrupted: waiting for running PDFs is skipped; unfinished PDFs stay in place")
            for fut in running:
                fut.cancel()
            raise

    elapsed = time.perf_counter() - started
    log.info("done: %d ok, %d failed, %d images, %.0fs (%.2f PDFs/s)", counts["ok"], counts["failed"],
             counts["images"], elapsed, len(pdfs) / max(elapsed, 1e-6))
    log.info("log %s | report %s", log_file, report_path)
    return 0 if counts["failed"] == 0 else 1
