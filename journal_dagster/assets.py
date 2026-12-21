"""The seven pipeline components as Dagster assets, partitioned by publication date.

Partition key = the journal's Date of Publication (yyyy-MM-dd, IST). Every asset works in
c:/workarea/processing/{dd-MM-yyyy}/{Component}/ for that date.

    JournalDownloader ─┬─> JournalRenewalsExtractor ───────────────────────────────┐
                       ├─> JournalDesignsExtractor ──> JournalIngestionProcessor ──┼─> JournalPdfCleanup
                       └─> JournalDesignPDFDownloader ─┬───────────────────────────┘
                                                       └─> JournalDesignImageExtractor ─┐
                         JournalIngestionProcessor ─────────────────────────────────────┴─> DesignSecondaryImagesSQLGenerator

The three components after JournalDownloader run in parallel (multiprocess executor).
Each asset calls the component's run(); that call already handles logging, the job API
(POST/PUT /job/journal) and the status file used by the e-mail report. A component whose
status is FAILED fails its Dagster step, so the run-failure sensor e-mails the report.
"""

from dagster import (
    AssetExecutionContext,
    Config,
    DailyPartitionsDefinition,
    Failure,
    MaterializeResult,
    MetadataValue,
    asset,
)

from .core.components import (
    design_image_extractor,
    design_pdf_downloader,
    designs_extractor,
    ingestion_processor,
    journal_downloader,
    renewals_extractor,
    secondary_images_sql,
)
from .core.config import log_dir, run_context, settings

GROUP = "journal_pipeline"
TIMEZONE = settings().get("timezone", "Asia/Kolkata")

# One partition per day; only the dates a journal is published on are ever run.
# end_offset=1 makes today's partition available during the day.
PARTITIONS = DailyPartitionsDefinition(start_date="2026-01-01", timezone=TIMEZONE, end_offset=1)


class LimitConfig(Config):
    """Optional: process only the first N designs (0 = all). Useful for a test run."""
    limit: int = 0


def _result(context: AssetExecutionContext, summary: dict) -> MaterializeResult:
    """Turn a component summary into asset metadata; fail the step when the component FAILED."""
    status = summary.get("status")
    ctx = run_context(context.partition_key)
    metadata = {
        "status": status,
        "journal_no": summary.get("journal_no") or "-",
        "succeeded": summary.get("succeeded_count", 0),
        "failed": summary.get("failed_count", 0),
        "log_file": MetadataValue.path(str(log_dir() / ctx.folder_name / f"{summary['component']}.log")),
    }
    for key, value in (summary.get("metrics") or {}).items():
        if value is None:
            continue
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            metadata[key] = value
        elif isinstance(value, str) and (value.endswith(".sql") or value.endswith(".csv")):
            metadata[key] = MetadataValue.path(value)
        else:
            metadata[key] = str(value)
    if summary.get("failures"):
        lines = [f"- {f['item']}: {f['reason']}" for f in summary["failures"][:50]]
        metadata["failures"] = MetadataValue.md("\n".join(lines))
    if summary.get("warnings"):
        metadata["warnings"] = MetadataValue.md("\n".join(f"- {w}" for w in summary["warnings"][:50]))

    context.log.info("%s finished: %s (%s ok, %s failed)", summary["component"], status,
                     metadata["succeeded"], metadata["failed"])
    if status == "FAILED":
        raise Failure(description=f"{summary['component']} FAILED: "
                                  f"{summary.get('error') or summary.get('failures', [])[:3]}",
                      metadata=metadata)
    return MaterializeResult(metadata=metadata)


# ------------------------------------------------------------------------- 1
@asset(name="JournalDownloader", group_name=GROUP, partitions_def=PARTITIONS,
       description="Downloads today's 'Part IV/V/VI/VII - Designs' journal as {JournalNo}.pdf "
                   "(via .pdf.tmp) into JournalDownloader/output. 10 retries on timeout.")
def journal_downloader_asset(context: AssetExecutionContext) -> MaterializeResult:
    return _result(context, journal_downloader.run(context.partition_key))


# ------------------------------------------------------------------------- 2, 3, 4 (parallel)
@asset(name="JournalRenewalsExtractor", group_name=GROUP, partitions_def=PARTITIONS,
       deps=["JournalDownloader"],
       description="COPYRIGHT PUBLICATION table -> UPDATE designs.\"DESIGN_DETAIL\" SET \"RENEWED_DATE\" "
                   "SQL file in JournalRenewalsExtractor/output/sql (not executed).")
def journal_renewals_extractor_asset(context: AssetExecutionContext) -> MaterializeResult:
    return _result(context, renewals_extractor.run(context.partition_key))


@asset(name="JournalDesignsExtractor", group_name=GROUP, partitions_def=PARTITIONS,
       deps=["JournalDownloader"],
       description="For each Design Number in REGISTRATION OF DESIGNS: GetCaptchaImage -> "
                   "{designNumber}.png|jpg, then ViewPopupApplicationDetails (4 retries) -> {designNumber}.json.")
def journal_designs_extractor_asset(context: AssetExecutionContext, config: LimitConfig) -> MaterializeResult:
    return _result(context, designs_extractor.run(context.partition_key, limit=config.limit or None))


@asset(name="JournalDesignPDFDownloader", group_name=GROUP, partitions_def=PARTITIONS,
       deps=["JournalDownloader"],
       description="Follows each design's 'All Views' link and saves {designNumber}.pdf "
                   "(via .pdf.tmp) into JournalDesignPDFDownloader/output.")
def journal_design_pdf_downloader_asset(context: AssetExecutionContext, config: LimitConfig) -> MaterializeResult:
    return _result(context, design_pdf_downloader.run(context.partition_key, limit=config.limit or None))


# ------------------------------------------------------------------------- 5
@asset(name="JournalDesignImageExtractor", group_name=GROUP, partitions_def=PARTITIONS,
       deps=["JournalDesignPDFDownloader"],
       description="Moves the design PDFs to JournalDesignImageExtractor/input and runs pdf2image; "
                   "view images go to JournalDesignImageExtractor/output.")
def journal_design_image_extractor_asset(context: AssetExecutionContext) -> MaterializeResult:
    return _result(context, design_image_extractor.run(context.partition_key))


# ------------------------------------------------------------------------- 6
@asset(name="JournalIngestionProcessor", group_name=GROUP, partitions_def=PARTITIONS,
       deps=["JournalDesignsExtractor"],
       description="Moves JSON + image pairs to JournalIngestionProcessor/input, then POST /designs, "
                   "/embeddings/dino (DinoV3 B16), /embeddings/premium (DinoV3 L16), "
                   "/embeddings/siglip/{id} (SigLIP v2); deletes each pair once ingested.")
def journal_ingestion_processor_asset(context: AssetExecutionContext) -> MaterializeResult:
    return _result(context, ingestion_processor.run(context.partition_key, delete_journal_pdf=False))


@asset(name="JournalPdfCleanup", group_name=GROUP, partitions_def=PARTITIONS,
       deps=["JournalIngestionProcessor", "JournalDesignsExtractor", "JournalRenewalsExtractor",
             "JournalDesignPDFDownloader"],
       description="Last step of JournalIngestionProcessor: deletes {JournalNo}.pdf from "
                   "JournalDownloader/output once all processing that reads it is complete.")
def journal_pdf_cleanup_asset(context: AssetExecutionContext) -> MaterializeResult:
    result = ingestion_processor.cleanup_journal_pdf(
        context.partition_key,
        required_ok=("JournalDesignsExtractor", "JournalRenewalsExtractor", "JournalDesignPDFDownloader"))
    if result["deleted"]:
        context.log.info("deleted %s", result["journal_pdf"])
    elif result["journal_pdf"]:
        context.log.warning("kept %s: %s", result["journal_pdf"], "; ".join(result["blockers"]))
    return MaterializeResult(metadata={
        "journal_pdf": result["journal_pdf"] or "-",
        "deleted": result["deleted"],
        "kept_because": "; ".join(result["blockers"]) or "-",
    })


# ------------------------------------------------------------------------- 7
@asset(name="DesignSecondaryImagesSQLGenerator", group_name=GROUP, partitions_def=PARTITIONS,
       deps=["JournalDesignImageExtractor", "JournalIngestionProcessor"],
       description="Secondary view images -> INSERT INTO designs.\"IMAGES\" SQL file (not executed). "
                   "Reads \"ID\" from DESIGN_DETAIL; reports primary and secondary image counts.")
def design_secondary_images_sql_asset(context: AssetExecutionContext) -> MaterializeResult:
    summary = secondary_images_sql.run(context.partition_key)
    m = summary.get("metrics") or {}
    if "primary_images" in m:
        context.log.info("PRIMARY images: %s | SECONDARY images: %s", m["primary_images"], m["secondary_images"])
    return _result(context, summary)


DOWNLOAD_ASSETS = [journal_downloader_asset]
PROCESSING_ASSETS = [
    journal_renewals_extractor_asset,
    journal_designs_extractor_asset,
    journal_design_pdf_downloader_asset,
    journal_design_image_extractor_asset,
    journal_ingestion_processor_asset,
    journal_pdf_cleanup_asset,
    design_secondary_images_sql_asset,
]
ALL_ASSETS = DOWNLOAD_ASSETS + PROCESSING_ASSETS
