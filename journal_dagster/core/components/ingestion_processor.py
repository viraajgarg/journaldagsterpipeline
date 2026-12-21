"""6. JournalIngestionProcessor

1. Every {designNumber}.json in JournalDesignsExtractor/output that has its {designNumber}.png|jpg
   is moved (both files) to JournalIngestionProcessor/input.
2. For each pair in input:
     POST /designs                         (create the design: data JSON + image)
     POST /embeddings/dino                 (DinoV3 B16)
     POST /embeddings/premium              (DinoV3 L16)
     POST /embeddings/siglip/{design_num_id} (SigLIP v2)
   When all four succeed the JSON and image are deleted from input and the design is added to
   _status/ingested.txt. A design that fails keeps its files in input, so the next run retries it
   (steps that already worked are remembered in _status/ingestion_progress.json and not repeated).
3. When every design is ingested, {JournalNo}.pdf is deleted from JournalDownloader/output.
   If any design failed the PDF is kept so the run can be repeated, and the e-mail says so.
   In Dagster this last step is the separate JournalPdfCleanup asset (cleanup_journal_pdf below),
   so the PDF is deleted only after the parallel components that also read it have finished.
"""
from __future__ import annotations

import json
import shutil
import threading
from pathlib import Path

from ..api_client import ApiError, DesignApi
from ..config import run_context, settings
from ..tracking import ComponentRun, NothingToProcess

COMPONENT = "JournalIngestionProcessor"
SOURCE = "JournalDesignsExtractor"
IMAGE_EXTS = (".jpg", ".png", ".jpeg", ".gif", ".bmp", ".webp")
STEPS = ("design", "dino", "premium", "siglip")


def find_image(folder: Path, design: str) -> Path | None:
    for ext in IMAGE_EXTS:
        p = folder / f"{design}{ext}"
        if p.exists():
            return p
    return None


def design_payload(d: dict, journal_no: str | None, journal_date_iso: str) -> dict:
    """The 'data' field of POST /designs (JSON-encoded design, applicant and priority details)."""
    payload = {
        "design_num_id": d["design_num_id"],
        "filing_date": d.get("filing_date") or d.get("journal_date") or journal_date_iso,
        "article_name": d.get("article_name") or "",
        "class": d.get("class") or "",
        "journal_num": d.get("journal_num") or journal_no,
        "journal_date": d.get("journal_date") or journal_date_iso,
        "applicants": [a for a in d.get("applicants") or [] if a.get("applicant_name")],
        "priorities": [p for p in d.get("priorities") or []
                       if p.get("application_number") and p.get("date_of_filing_conversion_country")],
    }
    return payload


class Progress:
    """Remembers which API steps already succeeded per design (survives re-runs)."""

    def __init__(self, path: Path):
        self.path = path
        self.lock = threading.Lock()
        self.data: dict[str, list[str]] = json.loads(path.read_text(encoding="utf-8")) if path.exists() else {}

    def done(self, design: str, step: str) -> bool:
        return step in self.data.get(design, [])

    def mark(self, design: str, step: str) -> None:
        with self.lock:
            self.data.setdefault(design, []).append(step)
            self.path.write_text(json.dumps(self.data, indent=1), encoding="utf-8")


def run(run_date=None, delete_journal_pdf: bool = True) -> dict:
    ctx = run_context(run_date)
    api_cfg = settings()["api"]
    with ComponentRun(COMPONENT, ctx, journal_no=ctx.journal_no()) as tracker:
        log = tracker.log
        src = ctx.dir(SOURCE)
        in_dir = ctx.dir(COMPONENT, "input")

        # 1. move complete JSON + image pairs
        moved = 0
        for js in sorted(src.glob("*.json")):
            image = find_image(src, js.stem)
            if not image:
                tracker.warn(f"{js.name}: no matching image, left in {SOURCE}/output")
                continue
            shutil.move(str(image), str(in_dir / image.name))
            shutil.move(str(js), str(in_dir / js.name))
            moved += 1
        tracker.metric("pairs_moved_to_input", moved)

        pairs = [(js, find_image(in_dir, js.stem)) for js in sorted(in_dir.glob("*.json"))]
        pairs = [(js, img) for js, img in pairs if img]
        if not pairs:
            raise NothingToProcess("no design JSON/image pairs to ingest")

        api: DesignApi = tracker.api
        progress = Progress(ctx.status_dir / "ingestion_progress.json")
        ledger = ctx.status_dir / "ingested.txt"
        journal_date_iso = f"{ctx.run_date.isoformat()}T00:00:00"
        name_mode = api_cfg.get("embedding_name", "design_num_id")

        for js, img in pairs:
            design = js.stem
            try:
                d = json.loads(js.read_text(encoding="utf-8"))
                d.setdefault("design_num_id", design)
                meta = {"design_num_id": design, "journal_num": d.get("journal_num") or ctx.journal_no(),
                        "article_name": d.get("article_name"), "class": d.get("class"), "image": img.name}
                name = design if name_mode == "design_num_id" else img.name

                if not progress.done(design, "design"):
                    try:
                        api.create_design(design_payload(d, ctx.journal_no(), journal_date_iso), [img])
                    except ApiError as exc:
                        if exc.status == 409 or (exc.status in (400, 422) and "exist" in str(exc).lower()):
                            tracker.warn(f"{design}: already in the database, continuing with embeddings")
                        else:
                            raise
                    progress.mark(design, "design")
                if not progress.done(design, "dino"):
                    api.dino_embedding(img, name, meta)
                    progress.mark(design, "dino")
                if not progress.done(design, "premium"):
                    api.premium_embedding(img, name, meta)
                    progress.mark(design, "premium")
                if not progress.done(design, "siglip"):
                    api.siglip_embedding(design)
                    progress.mark(design, "siglip")

                js.unlink()
                img.unlink()
                with open(ledger, "a", encoding="utf-8") as fh:
                    fh.write(design + "\n")
                tracker.ok(design)
                log.info("%s ingested (design + 3 embeddings)", design)
            except Exception as exc:
                tracker.fail(design, f"ingestion failed: {exc}")

        tracker.metric("left_in_input", len(list(in_dir.glob("*.json"))))

        # 3. delete the journal PDF once everything is ingested
        journal_pdf = ctx.journal_pdf()
        if not delete_journal_pdf:
            pass   # done by cleanup_journal_pdf() once the other readers of the PDF have finished
        elif journal_pdf and not tracker.failures and not list(in_dir.glob("*.json")):
            journal_pdf.unlink()
            log.info("all designs ingested; deleted %s", journal_pdf)
            tracker.metric("journal_pdf_deleted", journal_pdf.name)
        elif journal_pdf:
            tracker.warn(f"{journal_pdf.name} kept because {len(tracker.failures)} design(s) failed; "
                         "re-run the pipeline for this date to retry them")
    return tracker.summary()


def cleanup_journal_pdf(run_date=None, required_ok: tuple[str, ...] = ()) -> dict:
    """Delete {JournalNo}.pdf from JournalDownloader/output once all processing is complete.

    Deleted only when JournalIngestionProcessor ingested everything (nothing left in its input)
    and every component in required_ok finished SUCCEEDED or SKIPPED.
    Otherwise the PDF is kept so that the run can be repeated.
    """
    ctx = run_context(run_date)
    pdf = ctx.journal_pdf()
    status_of = {}
    for comp in (COMPONENT, *required_ok):
        f = ctx.status_dir / f"{comp}.json"
        status_of[comp] = json.loads(f.read_text(encoding="utf-8")).get("status") if f.exists() else "NOT RUN"
    left = list((ctx.root / COMPONENT / "input").glob("*.json")) if (ctx.root / COMPONENT / "input").is_dir() else []
    # a PARTIAL_SUCCESS keeps the PDF too: a re-run needs it to retry the failed designs
    blockers = [f"{c} is {st}" for c, st in status_of.items() if st not in ("SUCCEEDED", "SKIPPED")]
    if left:
        blockers.append(f"{len(left)} design(s) still waiting in {COMPONENT}/input")
    result = {"journal_pdf": pdf.name if pdf else None, "deleted": False, "blockers": blockers,
              "statuses": status_of}
    if pdf and not blockers:
        pdf.unlink()
        result["deleted"] = True
    # recorded in the ingestion status so the e-mail report shows it
    f = ctx.status_dir / f"{COMPONENT}.json"
    if f.exists():
        data = json.loads(f.read_text(encoding="utf-8"))
        if result["deleted"]:
            data.setdefault("metrics", {})["journal_pdf_deleted"] = pdf.name
        elif pdf:
            data.setdefault("warnings", []).append(
                f"{pdf.name} kept ({'; '.join(blockers)}); re-run the pipeline for this date to retry")
        f.write_text(json.dumps(data, indent=2, default=str), encoding="utf-8")
    return result
